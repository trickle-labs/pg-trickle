//! E2E tests for extension upgrade/migration safety (Category L).
//!
//! Two groups of tests:
//!
//! **L1–L7 (schema stability):** Run against the standard E2E image. Verify
//! catalog schema, indexes, event triggers, and views are correct. These
//! run on every E2E test invocation.
//!
//! **L8–L13 (true upgrade path):** Run against the upgrade E2E image
//! (`pg_trickle_upgrade_e2e:latest`). Install old version, populate data,
//! run `ALTER EXTENSION UPDATE`, and verify everything still works.
//! Requires: `./tests/build_e2e_upgrade_image.sh` (or `just build-upgrade-image`).
//! Set `PGS_E2E_IMAGE=pg_trickle_upgrade_e2e:latest` to run these.
//!
//! See `plans/sql/PLAN_UPGRADE_MIGRATIONS.md` for the full upgrade strategy.
//!
//! Prerequisites: `./tests/build_e2e_image.sh`

mod e2e;

use e2e::E2eDb;

const CURRENT_PG_TRICKLE_VERSION: &str = env!("CARGO_PKG_VERSION");
const UPDATE_TO_CURRENT: &str = concat!(
    "ALTER EXTENSION pg_trickle UPDATE TO '",
    env!("CARGO_PKG_VERSION"),
    "'"
);

// ══════════════════════════════════════════════════════════════════════
// L1 — Catalog schema matches expected columns
// ══════════════════════════════════════════════════════════════════════

/// Verify that the `pgt_stream_tables` catalog table has all expected
/// columns with correct types. This catches accidental schema drift
/// and ensures migration scripts know the baseline schema.
#[tokio::test]
async fn test_upgrade_catalog_schema_stability() {
    let db = E2eDb::new().await.with_extension().await;

    // Expected columns in pgt_stream_tables (alphabetical)
    let expected_columns = vec![
        ("ann_churn_generation", "bigint"),
        ("ann_churn_operations", "bigint"),
        ("ann_refresh_epoch", "bigint"),
        ("auto_threshold", "double precision"),
        ("blow_reason", "text"),
        ("blown_at", "timestamp with time zone"),
        ("column_lineage", "jsonb"),
        ("consecutive_errors", "integer"),
        ("contract_generation", "bigint"),
        ("created_at", "timestamp with time zone"),
        ("data_timestamp", "timestamp with time zone"),
        ("defining_query", "text"),
        ("defining_query_hash", "bigint"),
        ("defining_search_path", "text"),
        ("diamond_consistency", "text"),
        ("diamond_schedule_policy", "text"),
        ("downstream_publication_name", "text"),
        ("effective_refresh_mode", "text"),
        ("freshness_deadline_ms", "bigint"),
        ("frontier", "jsonb"),
        ("function_hashes", "text"),
        ("functions_used", "ARRAY"),
        ("fuse_ceiling", "bigint"),
        ("fuse_mode", "text"),
        ("fuse_over_ceiling_cycles", "integer"),
        ("fuse_sensitivity", "integer"),
        ("fuse_state", "text"),
        ("has_keyless_source", "boolean"),
        ("is_append_only", "boolean"),
        ("is_populated", "boolean"),
        ("last_error_at", "timestamp with time zone"),
        ("last_error_code", "text"),
        ("last_error_message", "text"),
        ("last_error_retryable", "boolean"),
        ("last_fixpoint_iterations", "integer"),
        ("last_full_ms", "double precision"),
        ("last_refresh_at", "timestamp with time zone"),
        ("max_delta_fraction", "double precision"),
        ("max_differential_joins", "integer"),
        ("needs_reinit", "boolean"),
        ("original_query", "text"),
        ("orchestration_mode", "text"),
        ("pgt_id", "bigint"),
        ("pgt_name", "text"),
        ("pgt_relid", "oid"),
        ("pgt_schema", "text"),
        ("pooler_compatibility_mode", "boolean"),
        ("refresh_tier", "text"),
        ("requested_cdc_mode", "text"),
        ("refresh_mode", "text"),
        ("recovery_generation", "bigint"),
        ("requested_refresh_mode", "text"),
        ("refresh_reason", "text"),
        ("refresh_reason_detail", "text"),
        ("row_identity_version", "smallint"),
        ("row_probe_version", "smallint"),
        ("scc_id", "integer"),
        ("schedule", "text"),
        ("self_heal_lock_backoff_exponent", "smallint"),
        ("self_heal_success_streak", "smallint"),
        ("self_heal_work_mem_percent", "smallint"),
        ("shadow_table_name", "text"),
        ("st_partition_key", "text"),
        ("st_placement", "text"), // CITUS-3: v0.32.0
        ("status", "text"),
        ("storage_backend", "text"),       // v0.36.0: CORR-2/UX-3
        ("storage_fillfactor", "integer"), // v0.73.0: HOT-1
        ("target_freshness_mode", "text"),
        ("tentative_frontier", "jsonb"),
        ("temporal_mode", "boolean"), // v0.36.0: CORR-1/UX-1
        ("topk_limit", "integer"),
        ("topk_offset", "integer"),
        ("topk_order_by", "text"),
        ("updated_at", "timestamp with time zone"),
        ("window_strategy", "jsonb"),
        // v0.47.0: VP-1/VP-2 — post-refresh action hooks
        ("post_refresh_action", "text"),
        ("reindex_drift_threshold", "double precision"),
        ("rows_changed_since_last_reindex", "bigint"),
        ("last_reindex_at", "timestamp with time zone"),
        ("in_shadow_build", "boolean"),
        ("query_complexity_class", "text"), // v0.78.0: P-2
    ];

    for (col_name, expected_type) in &expected_columns {
        let exists: bool = db
            .query_scalar(&format!(
                "SELECT EXISTS( \
                    SELECT 1 FROM information_schema.columns \
                    WHERE table_schema = 'pgtrickle' \
                      AND table_name = 'pgt_stream_tables' \
                      AND column_name = '{col_name}' \
                      AND data_type LIKE '%{expected_type}%' \
                )"
            ))
            .await;
        assert!(
            exists,
            "Column '{col_name}' with type containing '{expected_type}' not found in catalog"
        );
    }

    // Verify total column count to detect unexpected additions
    let col_count: i64 = db
        .query_scalar(
            "SELECT count(*) FROM information_schema.columns \
             WHERE table_schema = 'pgtrickle' AND table_name = 'pgt_stream_tables'",
        )
        .await;
    assert_eq!(
        col_count,
        expected_columns.len() as i64,
        "Unexpected number of columns in pgt_stream_tables (schema drift?)"
    );
}

// ══════════════════════════════════════════════════════════════════════
// L2 — Catalog indexes survive extension lifecycle
// ══════════════════════════════════════════════════════════════════════

/// Verify that expected indexes exist on catalog tables.
#[tokio::test]
async fn test_upgrade_catalog_indexes_present() {
    let db = E2eDb::new().await.with_extension().await;

    let expected_indexes = vec![
        ("pgt_stream_tables", "idx_pgt_status"),
        ("pgt_stream_tables", "idx_pgt_name"),
        ("pgt_snapshots", "idx_pgt_snapshots_pgt_id"),
        ("pgt_dependencies", "idx_deps_source"),
        ("pgt_refresh_history", "idx_hist_pgt_completed_full"),
    ];

    for (table, index) in &expected_indexes {
        let exists: bool = db
            .query_scalar(&format!(
                "SELECT EXISTS( \
                    SELECT 1 FROM pg_indexes \
                    WHERE schemaname = 'pgtrickle' \
                      AND tablename = '{table}' \
                      AND indexname = '{index}' \
                )"
            ))
            .await;
        assert!(exists, "Index '{index}' on '{table}' not found");
    }
}

#[tokio::test]
async fn test_upgrade_migration_era_catalog_tables_and_config_dump_policy_present() {
    let db = E2eDb::new().await.with_extension().await;

    for table_name in ["pgt_snapshots", "pgt_subscriptions", "pgt_capture_instance"] {
        let exists: bool = db
            .query_scalar(&format!(
                "SELECT EXISTS( \
                    SELECT 1 FROM information_schema.tables \
                    WHERE table_schema = 'pgtrickle' \
                      AND table_name = '{table_name}' \
                )"
            ))
            .await;
        assert!(exists, "Table 'pgtrickle.{table_name}' not found");
    }

    let config_dump_relations: Vec<String> = sqlx::query_scalar(
        "SELECT format('%I.%I', n.nspname, c.relname) \
         FROM pg_extension ext \
         JOIN LATERAL unnest(ext.extconfig) AS cfg(relid) ON true \
         JOIN pg_class c ON c.oid = cfg.relid \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE ext.extname = 'pg_trickle' \
         ORDER BY 1",
    )
    .fetch_all(&db.pool)
    .await
    .expect("load pg_extension_config_dump registrations");

    for relation in [
        "pgtrickle.pgt_snapshots",
        "pgtrickle.pgt_subscriptions",
        "pgtrickle.pgt_capture_instance",
    ] {
        assert!(
            config_dump_relations.iter().any(|item| item == relation),
            "Config-dump policy missing for {relation}"
        );
    }
}

// ══════════════════════════════════════════════════════════════════════
// L3 — DROP EXTENSION CASCADE + CREATE EXTENSION round-trip
// ══════════════════════════════════════════════════════════════════════

/// Simulate the destructive upgrade path: DROP EXTENSION CASCADE + fresh
/// CREATE EXTENSION. After round-trip, the extension must be fully
/// functional (create ST, refresh, verify).
#[tokio::test]
async fn test_upgrade_drop_recreate_roundtrip() {
    // This test deliberately drops the entire extension. Under the full E2E
    // harness, isolate it from other tests and disable scheduler activity so
    // DROP EXTENSION cannot deadlock with an overlapping background refresh.
    // The light harness has no scheduler and shares its server across tests,
    // so do not modify a server-wide GUC in that configuration.
    let db = E2eDb::new_dedicated().await.with_extension().await;
    #[cfg(not(feature = "light-e2e"))]
    db.alter_system_set_and_wait("pg_trickle.enabled", "false", "off")
        .await;

    // Create a source + ST to have data in the system
    db.execute("CREATE TABLE lr_src (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute("INSERT INTO lr_src VALUES (1, 'hello'), (2, 'world')")
        .await;
    db.create_st("lr_st", "SELECT id, val FROM lr_src", "1m", "FULL")
        .await;
    assert_eq!(db.count("public.lr_st").await, 2);

    // DROP EXTENSION CASCADE — this destroys all pg_trickle objects
    db.execute("DROP EXTENSION pg_trickle CASCADE").await;

    // Verify cleanup: catalog tables gone
    let schemas_exist: bool = db
        .query_scalar(
            "SELECT EXISTS( \
                SELECT 1 FROM information_schema.schemata \
                WHERE schema_name = 'pgtrickle' \
            )",
        )
        .await;
    assert!(!schemas_exist, "pgtrickle schema should be dropped");

    // Source table must survive the DROP EXTENSION
    assert_eq!(db.count("lr_src").await, 2);

    // Re-create extension
    db.execute("CREATE EXTENSION pg_trickle CASCADE").await;

    // Verify extension is fully functional after round-trip
    db.create_st(
        "lr_st_new",
        "SELECT id, val FROM lr_src",
        "1m",
        "DIFFERENTIAL",
    )
    .await;
    assert_eq!(db.count("public.lr_st_new").await, 2);

    // Mutate and refresh
    db.execute("INSERT INTO lr_src VALUES (3, 'again')").await;
    db.refresh_st_until_converged("lr_st_new").await;
    db.assert_st_matches_query("public.lr_st_new", "SELECT id, val FROM lr_src")
        .await;
}

// ══════════════════════════════════════════════════════════════════════
// L4 — Extension version matches Cargo.toml
// ══════════════════════════════════════════════════════════════════════

/// Verify the installed extension version matches the expected version
/// from Cargo.toml. This catches version mismatch between the binary
/// and the control file.
#[tokio::test]
async fn test_upgrade_extension_version_consistency() {
    let db = E2eDb::new().await.with_extension().await;

    let version: String = db
        .query_scalar("SELECT extversion FROM pg_extension WHERE extname = 'pg_trickle'")
        .await;

    // The version should be a valid semver string
    assert!(
        version.contains('.'),
        "Extension version '{}' doesn't look like semver",
        version
    );

    // Verify it's accessible via our version function too
    let fn_version: String = db.query_scalar("SELECT pgtrickle.version()").await;
    assert_eq!(
        version, fn_version,
        "pg_extension version ({}) must match pgtrickle.version() ({})",
        version, fn_version
    );
}

async fn batch_token_indexes(db: &E2eDb) -> (i64, bool) {
    sqlx::query_as(
        "SELECT pk.conindid::bigint, \
                to_regclass('pgtrickle.pgt_output_delta_batches_pgt_token_idx') IS NOT NULL \
         FROM pg_constraint pk JOIN pg_index i ON i.indexrelid = pk.conindid \
         WHERE pk.conrelid = 'pgtrickle.pgt_output_delta_batches'::regclass \
           AND pk.contype = 'p' AND i.indisvalid AND i.indisprimary \
           AND pg_get_constraintdef(pk.oid) = 'PRIMARY KEY (pgt_id, batch_token)'",
    )
    .fetch_one(&db.pool)
    .await
    .expect("valid batch token primary key")
}

#[tokio::test]
async fn test_fresh_batch_token_index() {
    let db = E2eDb::new().await.with_extension().await;
    let (_, secondary) = batch_token_indexes(&db).await;
    assert!(!secondary);
}

#[tokio::test]
#[ignore]
async fn test_upgrade_removes_only_original_batch_token_index() {
    // This regression targets the specific migration that removes the index, not a version fallback.
    const FROM_VERSION: &str = "0.110.0";
    const TO_VERSION: &str = "0.111.0";
    if std::env::var("PGS_UPGRADE_FROM").as_deref() != Ok(FROM_VERSION)
        || std::env::var("PGS_UPGRADE_TO").as_deref() != Ok(TO_VERSION)
    {
        return;
    }
    for customized in [false, true] {
        let db = E2eDb::new_without_extension().await;
        db.execute("CREATE EXTENSION pg_trickle VERSION '0.110.0' CASCADE")
            .await;
        e2e::disable_scheduler(&db).await;
        let (primary, secondary) = batch_token_indexes(&db).await;
        assert!(secondary);
        if customized {
            db.execute(
                "ALTER INDEX pgtrickle.pgt_output_delta_batches_pgt_token_idx SET (fillfactor = 80)",
            )
            .await;
        }
        db.execute(
            "CREATE INDEX independent_token_idx \
             ON pgtrickle.pgt_output_delta_batches (pgt_id, batch_token)",
        )
        .await;
        db.execute("ALTER EXTENSION pg_trickle UPDATE TO '0.111.0'")
            .await;
        assert_eq!(batch_token_indexes(&db).await, (primary, customized));
        let independent: bool = db
            .query_scalar("SELECT to_regclass('pgtrickle.independent_token_idx') IS NOT NULL")
            .await;
        assert!(independent);
    }
}

// ══════════════════════════════════════════════════════════════════════
// L5 — Dependencies table schema stability
// ══════════════════════════════════════════════════════════════════════

/// Verify that `pgt_dependencies` has all expected columns. Upgrade
/// migrations must know this schema to add/alter columns safely.
#[tokio::test]
async fn test_upgrade_dependencies_schema_stability() {
    let db = E2eDb::new().await.with_extension().await;

    let expected_dep_columns = vec![
        "pgt_id",
        "source_relid",
        "source_type",
        "columns_used",
        "column_snapshot",
        "schema_fingerprint",
        "cdc_mode",
        "slot_name",
        "decoder_confirmed_lsn",
        "transition_started_at",
        "source_stable_name", // CITUS-4: v0.32.0
        "source_placement",   // CITUS-3: v0.32.0
    ];

    for col_name in &expected_dep_columns {
        let exists: bool = db
            .query_scalar(&format!(
                "SELECT EXISTS( \
                    SELECT 1 FROM information_schema.columns \
                    WHERE table_schema = 'pgtrickle' \
                      AND table_name = 'pgt_dependencies' \
                      AND column_name = '{col_name}' \
                )"
            ))
            .await;
        assert!(exists, "Column '{col_name}' not found in pgt_dependencies");
    }
}

// ══════════════════════════════════════════════════════════════════════
// L6 — Event triggers survive extension lifecycle
// ══════════════════════════════════════════════════════════════════════

/// Verify event triggers are properly installed and functional after
/// CREATE EXTENSION. These triggers are critical for DDL monitoring.
#[tokio::test]
async fn test_upgrade_event_triggers_installed() {
    let db = E2eDb::new().await.with_extension().await;

    let triggers = vec!["pg_trickle_ddl_tracker", "pg_trickle_drop_tracker"];

    for trigger_name in &triggers {
        let exists: bool = db
            .query_scalar(&format!(
                "SELECT EXISTS( \
                    SELECT 1 FROM pg_event_trigger \
                    WHERE evtname = '{trigger_name}' \
                )"
            ))
            .await;
        assert!(
            exists,
            "Event trigger '{trigger_name}' not found after CREATE EXTENSION"
        );
    }
}

// ══════════════════════════════════════════════════════════════════════
// L7 — Views survive extension lifecycle
// ══════════════════════════════════════════════════════════════════════

/// Verify that monitoring views are created and queryable.
#[tokio::test]
async fn test_upgrade_monitoring_views_present() {
    let db = E2eDb::new().await.with_extension().await;

    let views = vec![
        "pgtrickle.stream_tables_info",
        "pgtrickle.pg_stat_stream_tables",
        "pgtrickle.pgt_cdc_status",
    ];

    for view in &views {
        // Just verify the view is queryable (no rows expected)
        let count: i64 = db
            .query_scalar(&format!("SELECT count(*) FROM {view}"))
            .await;
        assert_eq!(count, 0, "View {view} should be empty but queryable");
    }
}

// ══════════════════════════════════════════════════════════════════════
// L15 — v0.9.0 schema additions exist after fresh install
// ══════════════════════════════════════════════════════════════════════

/// Verify that tables and indexes introduced in v0.9.0 are present after
/// a fresh CREATE EXTENSION. Specifically asserts the Cross-Source Snapshot
/// Consistency table (pgt_refresh_groups) and its structure.
#[tokio::test]
async fn test_upgrade_v090_catalog_additions() {
    if upgrade_image_available() {
        eprintln!(
            "SKIP: test_upgrade_v090_catalog_additions is a fresh-install schema \
             assertion for the standard E2E image"
        );
        return;
    }

    let db = E2eDb::new().await.with_extension().await;

    // This test asserts schema additions introduced in the current development
    // line (v0.9.0-era features). In upgrade-matrix jobs that intentionally
    // install an older SQL version (for example 0.2.0), these objects are not
    // expected to exist. Skip unless installed SQL matches the current binary.
    let installed_version: String = db
        .query_scalar("SELECT extversion FROM pg_extension WHERE extname = 'pg_trickle'")
        .await;
    let lib_version = env!("CARGO_PKG_VERSION");
    if installed_version != lib_version {
        eprintln!(
            "SKIP: test_upgrade_v090_catalog_additions requires installed SQL \
             version to match binary version ({lib_version}), got {installed_version}"
        );
        return;
    }

    // pgt_refresh_groups must exist (added in 0.9.0 for Cross-Source Snapshot Consistency)
    let table_exists: bool = db
        .query_scalar(
            "SELECT EXISTS( \
                SELECT 1 FROM information_schema.tables \
                WHERE table_schema = 'pgtrickle' \
                  AND table_name = 'pgt_refresh_groups' \
            )",
        )
        .await;
    assert!(
        table_exists,
        "pgtrickle.pgt_refresh_groups must exist after fresh install"
    );

    // Verify all expected columns are present
    let expected_cols = vec![
        ("group_id", "integer"),
        ("group_name", "text"),
        ("member_oids", "ARRAY"),
        ("isolation", "text"),
        ("created_at", "timestamp with time zone"),
    ];
    for (col, typ) in &expected_cols {
        let exists: bool = db
            .query_scalar(&format!(
                "SELECT EXISTS( \
                    SELECT 1 FROM information_schema.columns \
                    WHERE table_schema = 'pgtrickle' \
                      AND table_name = 'pgt_refresh_groups' \
                      AND column_name = '{col}' \
                      AND data_type LIKE '%{typ}%' \
                )"
            ))
            .await;
        assert!(
            exists,
            "pgt_refresh_groups.{col} (type ~'{typ}') missing after fresh install"
        );
    }

    // The table should be empty on a fresh install
    let count: i64 = db
        .query_scalar("SELECT count(*) FROM pgtrickle.pgt_refresh_groups")
        .await;
    assert_eq!(
        count, 0,
        "pgt_refresh_groups should be empty after fresh install"
    );

    // Verify the unique constraint on group_name is functional
    db.execute(
        "INSERT INTO pgtrickle.pgt_refresh_groups (group_name, member_oids) \
         VALUES ('test_group', ARRAY[]::OID[])",
    )
    .await;
    let dup_result = sqlx::query(
        "INSERT INTO pgtrickle.pgt_refresh_groups (group_name, member_oids) \
         VALUES ('test_group', ARRAY[]::OID[])",
    )
    .execute(&db.pool)
    .await;
    assert!(
        dup_result.is_err(),
        "Duplicate group_name insert should fail (unique constraint)"
    );

    // Cleanup
    db.execute("DELETE FROM pgtrickle.pgt_refresh_groups WHERE group_name = 'test_group'")
        .await;
}

// ══════════════════════════════════════════════════════════════════════
// L8–L13 — True version-to-version upgrade tests
// ══════════════════════════════════════════════════════════════════════
//
// These tests require the upgrade E2E image:
//   PGS_E2E_IMAGE=pg_trickle_upgrade_e2e:latest
//
// They are #[ignore]d by default because the upgrade image must be built
// separately. Run with:
//   just test-upgrade 0.1.3 0.2.2
// which builds the image and sets the env var automatically.

/// Helper: returns true if the upgrade E2E image is available.
/// Used to skip tests gracefully when image isn't built.
fn upgrade_image_available() -> bool {
    matches!(std::env::var("PGS_UPGRADE_FROM"), Ok(v) if !v.is_empty())
}

#[cfg(not(feature = "light-e2e"))]
async fn quiesce_historical(db: &E2eDb) {
    // Drain first so a historical scheduler tick cannot block on quiesce's capture-row lock.
    assert!(
        db.query_scalar::<bool>("SELECT pgtrickle.drain(60)").await,
        "historical scheduler did not drain"
    );
    assert!(
        db.query_scalar::<bool>("SELECT pgtrickle.quiesce(60)")
            .await,
        "historical upgrade did not quiesce"
    );
    let state: String = db
        .query_scalar("SELECT state FROM pgtrickle.pgt_capture_instance WHERE singleton")
        .await;
    assert_eq!(state, "QUIESCED");
}

// A restart is required because PostgreSQL keeps loaded extension libraries
// in each backend until it exits.
#[cfg(not(feature = "light-e2e"))]
async fn switch_upgrade_files(db: &mut E2eDb, library: &str, sql_dir: &str, quiesce: bool) {
    if quiesce {
        quiesce_historical(db).await;
    }
    db.pool.close().await;
    let container = db.container_id().to_owned();
    let destination = format!("{container}:/usr/lib/postgresql/18/lib/pg_trickle.so");
    let sql_source = format!("{sql_dir}/.");
    let sql_destination = format!("{container}:/usr/share/postgresql/18/extension/");
    for args in [
        vec!["stop", &container],
        vec!["cp", library, &destination],
        vec!["cp", &sql_source, &sql_destination],
        vec!["start", &container],
    ] {
        let status = std::process::Command::new("docker")
            .args(&args)
            .status()
            .expect("execute upgrade container operation");
        assert!(
            status.success(),
            "upgrade container operation failed: {args:?}"
        );
    }
    db.pool = db.reconnect_after_restart().await;
}

#[cfg(not(feature = "light-e2e"))]
async fn install_historical(db: &mut E2eDb, quiesce: bool) {
    let root = std::env::var("PGS_UPGRADE_HISTORICAL_DIR")
        .expect("the upgrade suite must supply its verified historical package");
    switch_upgrade_files(
        db,
        &format!("{root}/lib/pg_trickle.so"),
        &format!("{root}/extension"),
        quiesce,
    )
    .await;
}

#[cfg(not(feature = "light-e2e"))]
async fn install_intermediate(db: &mut E2eDb, quiesce: bool) {
    let root = std::env::var("PGS_UPGRADE_INTERMEDIATE_DIR")
        .expect("the upgrade suite must supply its verified intermediate package");
    switch_upgrade_files(
        db,
        &format!("{root}/lib/pg_trickle.so"),
        &format!("{root}/extension"),
        quiesce,
    )
    .await;
}

#[cfg(not(feature = "light-e2e"))]
async fn install_candidate(db: &mut E2eDb, quiesce: bool) {
    let root = std::env::var("PGT_EXTENSION_DIR").expect("candidate package directory is required");
    assert!(
        quiesce,
        "candidate transition must drain historical refreshes"
    );
    quiesce_historical(db).await;
    let previous: i64 = db
        .query_scalar("SELECT COALESCE(max(refresh_id), 0) FROM pgtrickle.pgt_refresh_history")
        .await;
    let old_version: String = db
        .query_scalar("SELECT extversion FROM pg_extension WHERE extname='pg_trickle'")
        .await;
    let since = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("current time")
        .as_secs()
        .to_string();
    switch_upgrade_files(
        db,
        &format!("{root}/usr/lib/postgresql/18/lib/pg_trickle.so"),
        &format!("{root}/usr/share/postgresql/18/extension"),
        false,
    )
    .await;
    e2e::attest_release_installation(db.container_id());
    let warning = format!(
        "shared library is {} but installed SQL extension is {old_version}",
        env!("CARGO_PKG_VERSION")
    );
    let mut blocked = false;
    for _ in 0..30 {
        let output = std::process::Command::new("docker")
            .args(["logs", "--since", &since, db.container_id()])
            .output()
            .expect("read scheduler logs");
        let logs = String::from_utf8_lossy(&output.stderr);
        if logs.contains(&warning) && logs.contains("scheduler: refusing to refresh") {
            blocked = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    }
    assert!(
        blocked,
        "candidate scheduler did not report the version mismatch"
    );
    let after: i64 = db
        .query_scalar("SELECT COALESCE(max(refresh_id), 0) FROM pgtrickle.pgt_refresh_history")
        .await;
    assert_eq!(after, previous, "a refresh ran while versions differed");
}

#[cfg(not(feature = "light-e2e"))]
async fn prepare_intermediate_scheduler(db: &mut E2eDb, streams: &str) {
    db.execute("ALTER SYSTEM SET pg_trickle.enabled = 'off'")
        .await;
    install_intermediate(db, false).await;
    db.execute(&format!(
        "SELECT pgtrickle.pause_scheduler(ARRAY[{streams}])"
    ))
    .await;
    db.execute("ALTER SYSTEM RESET pg_trickle.enabled").await;
    db.execute("SELECT pg_reload_conf()").await;
    db.execute("SELECT pgtrickle.resume_all()").await;
    tokio::time::sleep(std::time::Duration::from_secs(15)).await;
}

#[cfg(not(feature = "light-e2e"))]
async fn refresh_identity_graph(db: &E2eDb, root: &str) {
    db.execute(&format!("SELECT * FROM pgtrickle.refresh_graph_strict(ARRAY['public.{root}'::regclass], (SELECT graph_digest FROM pgtrickle.graph_contract(ARRAY['public.{root}'::regclass])), 'ALLOW')")).await;
}

#[cfg(not(feature = "light-e2e"))]
async fn affected_historical_identity_scenario() {
    let mut db = E2eDb::new_dedicated().await;
    install_historical(&mut db, false).await;
    db.execute("CREATE EXTENSION pg_trickle VERSION '0.108.1' CASCADE")
        .await;
    db.execute("CREATE TABLE affected_src (key char(8) PRIMARY KEY, value int NOT NULL)")
        .await;
    db.execute("INSERT INTO affected_src VALUES (('ab' || chr(9))::bpchar, 1)")
        .await;
    db.create_st(
        "affected_root",
        "SELECT key, 100 / value AS value FROM affected_src",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.create_st(
        "affected_downstream",
        "SELECT key, value FROM affected_root",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['public.affected_root', 'public.affected_downstream'])").await;
    db.execute("SELECT pgtrickle.create_stream_table(name=>'affected_consumer', query=>'SELECT key FROM affected_src', schedule=>'1h', refresh_mode=>'DIFFERENTIAL', orchestration_mode=>'EXTERNAL')").await;
    refresh_identity_graph(&db, "affected_consumer").await;
    let consumer: String = db.query_scalar("SELECT consumer_id::text FROM pgtrickle.register_output_delta_consumer('public.affected_consumer'::regclass, 'affected-identity', (SELECT contract_digest FROM pgtrickle.stream_table_contract('public.affected_consumer'::regclass)), 'RESNAPSHOT_REQUIRED')").await;
    let frontier: i64 = db.query_scalar(&format!("SELECT acknowledged_batch_token FROM pgtrickle.pgt_output_delta_consumers WHERE consumer_id='{consumer}'::uuid")).await;
    db.execute("UPDATE affected_src SET value=2").await;
    install_intermediate(&mut db, true).await;
    db.execute("ALTER EXTENSION pg_trickle UPDATE TO '0.108.2'")
        .await;
    prepare_intermediate_scheduler(
        &mut db,
        "'public.affected_root','public.affected_downstream'",
    )
    .await;
    db.execute("INSERT INTO affected_src VALUES ('ab',4)").await;
    db.refresh_st("affected_root").await;
    db.execute("UPDATE affected_src SET value=5 WHERE key='ab'")
        .await;
    db.refresh_st("affected_root").await;
    let old_counts: (i64, i64, i64) = sqlx::query_as("SELECT count(*), count(*) FILTER (WHERE get_byte(__pgt_row_id,0)=2), count(*) FILTER (WHERE get_byte(__pgt_row_id,0)=3) FROM affected_root").fetch_one(&db.pool).await.expect("read historical identity multiset");
    assert_eq!(
        old_counts,
        (3, 1, 2),
        "published v0.108.2 must reproduce the specific mixed-identity defect"
    );
    let historical_diff: bool = db.query_scalar("SELECT EXISTS ((SELECT key, value FROM affected_root EXCEPT ALL SELECT key, 100/value FROM affected_src) UNION ALL (SELECT key, 100/value FROM affected_src EXCEPT ALL SELECT key, value FROM affected_root))").await;
    assert!(
        historical_diff,
        "the historical result must expose the reproduced discrepancy"
    );
    install_candidate(&mut db, true).await;
    db.execute(UPDATE_TO_CURRENT).await;
    db.execute("SELECT pgtrickle.resume_all()").await;
    db.execute("SELECT pgtrickle.rebuild_cdc_triggers()").await;
    let retained: (i64, bool) = sqlx::query_as("SELECT (SELECT count(*) FROM affected_root), needs_reinit FROM pgtrickle.pgt_stream_tables WHERE pgt_name='affected_root'").fetch_one(&db.pool).await.expect("inspect affected migration");
    assert_eq!(
        retained,
        (3, true),
        "migration must preserve rows and mark a protected rebuild"
    );
    db.refresh_st("affected_root").await;
    db.refresh_st("affected_downstream").await;
    db.assert_st_matches_query(
        "affected_root",
        "SELECT key, 100/value AS value FROM affected_src",
    )
    .await;
    db.assert_st_matches_query(
        "affected_downstream",
        "SELECT key, 100/value AS value FROM affected_src",
    )
    .await;
    let repaired: (i64, i64) = sqlx::query_as(
        "SELECT count(*), count(*) FILTER (WHERE get_byte(__pgt_row_id,0)=2) FROM affected_root",
    )
    .fetch_one(&db.pool)
    .await
    .expect("inspect repaired identities");
    assert_eq!(repaired, (2, 0));
    db.execute("UPDATE affected_src SET value=6 WHERE key='ab'")
        .await;
    db.refresh_st("affected_root").await;
    db.refresh_st("affected_downstream").await;
    db.assert_st_matches_query(
        "affected_root",
        "SELECT key, 100/value AS value FROM affected_src",
    )
    .await;
    db.assert_st_matches_query(
        "affected_downstream",
        "SELECT key, 100/value AS value FROM affected_src",
    )
    .await;
    let strategy: bool = db.query_scalar("SELECT h.action='DIFFERENTIAL' AND h.status='COMPLETED' AND NOT h.was_full_fallback FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING(pgt_id) WHERE s.pgt_name='affected_root' ORDER BY h.refresh_id DESC LIMIT 1").await;
    assert!(
        strategy,
        "the repaired root must subsequently refresh differentially"
    );
    let after: i64 = db.query_scalar(&format!("SELECT acknowledged_batch_token FROM pgtrickle.pgt_output_delta_consumers WHERE consumer_id='{consumer}'::uuid")).await;
    assert_eq!(after, frontier);
}

#[cfg(not(feature = "light-e2e"))]
#[tokio::test]
#[ignore]
async fn test_upgrade_embedding_helpers_from_01083() {
    if std::env::var("PGS_UPGRADE_FROM").as_deref() != Ok("0.108.3")
        || std::env::var("PGS_UPGRADE_TO").as_deref() != Ok(CURRENT_PG_TRICKLE_VERSION)
    {
        return;
    }
    let mut db = E2eDb::new_dedicated().await;
    install_historical(&mut db, false).await;
    db.execute("CREATE EXTENSION vector").await;
    db.execute("CREATE EXTENSION pg_trickle VERSION '0.108.3' CASCADE")
        .await;
    db.execute("INSERT INTO pgtrickle.pgt_scheduler_jobs (dag_version, unit_key, unit_kind, member_pgt_ids, root_pgt_id, status, scheduler_pid) VALUES (1, 'legacy', 'singleton', ARRAY[1]::bigint[], 1, 'PERMANENT_FAILED', 1)").await;
    db.execute("CREATE TABLE upgrade_epoch_storage (__pgt_row_id bytea, id int)")
        .await;
    db.execute(
        "INSERT INTO pgtrickle.pgt_stream_tables \
        (pgt_relid, pgt_name, pgt_schema, defining_query, original_query, refresh_mode, \
         requested_refresh_mode, status, is_populated, defining_search_path) \
        VALUES ('upgrade_epoch_storage'::regclass, 'upgrade_epoch_storage', 'public', \
         'SELECT 1 AS id', 'SELECT 1 AS id', 'FULL', 'FULL', 'ACTIVE', true, 'public, pg_catalog')",
    )
    .await;
    install_candidate(&mut db, true).await;
    db.execute(UPDATE_TO_CURRENT).await;
    db.execute("SELECT pgtrickle.resume_all()").await;
    let legacy_failure_recorded: bool = db.query_scalar("SELECT member_failure_recorded FROM pgtrickle.pgt_scheduler_jobs WHERE unit_key = 'legacy'").await;
    assert!(
        !legacy_failure_recorded,
        "old failures retain the scheduler safety net"
    );
    let guard_upgraded: bool = db.query_scalar("SELECT pgtrickle._centroid_rebase_reason(1, 1, 0, ARRAY[1.0]::float8[], ARRAY[1.0]::float8[]) IS NULL AND pgtrickle._centroid_rebase_reason(1, 1, 0, ARRAY[[1.0]]::float8[], ARRAY[1.0]::float8[]) = 'INVALID_STATE'").await;
    assert!(guard_upgraded, "upgrade must install the centroid guard");
    let marker_upgraded: bool = db.query_scalar("SELECT a.attnotnull AND pg_catalog.pg_get_expr(d.adbin, d.adrelid) = 'false' FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum WHERE a.attrelid = 'pgtrickle.pgt_centroid_states'::regclass AND a.attname = 'last_change_limit_rebase' AND NOT a.attisdropped").await;
    assert!(
        marker_upgraded,
        "upgrade must install the durable rebase marker"
    );
    let cost_markers: bool = db.query_scalar("SELECT count(*) = 2 FROM pg_catalog.pg_attribute a LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum WHERE a.attrelid = 'pgtrickle.pgt_centroid_states'::regclass AND NOT a.attisdropped AND ((a.attname = 'cost_rescan_active' AND a.atttypid = 'boolean'::regtype AND a.attnotnull AND pg_catalog.pg_get_expr(d.adbin, d.adrelid) = 'false') OR (a.attname = 'cost_rescan_xid' AND a.atttypid = 'xid8'::regtype AND NOT a.attnotnull AND d.adbin IS NULL))").await;
    assert!(
        cost_markers,
        "upgrade must install the transactional cost markers"
    );
    let delta: Vec<f64> = db.query_scalar("SELECT pgtrickle._centroid_delta(v, sign) FROM (VALUES (ARRAY[1]::real[], 1::smallint), (ARRAY[2]::real[], -1::smallint)) AS input(v, sign)").await;
    assert_eq!(delta, vec![0.0, 2.0, -1.0, 3.0]);
    let merged: Vec<f64> = db
        .query_scalar(
            "SELECT pgtrickle._centroid_merge(ARRAY[]::float8[], ARRAY[0,2,-1,3]::float8[], 1, true)",
        )
        .await;
    assert_eq!(merged, vec![0.0, 4.0, 2.0, -1.0, 3.0]);
    let initialized: Vec<f64> = db
        .query_scalar("SELECT pgtrickle._centroid_init(ARRAY[2,2,2,2]::float8[], 1)")
        .await;
    assert_eq!(initialized, vec![2.0, 2.0, 0.0, 2.0, 2.0]);
    let finalized: Vec<f32> = db
        .query_scalar("SELECT pgtrickle._centroid_finalize(ARRAY[2,2,0,2,2]::float8[], 1)")
        .await;
    assert_eq!(finalized, vec![1.0]);
    let epoch: i64 = db.query_scalar("SELECT ann_refresh_epoch FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'upgrade_epoch_storage'").await;
    assert_eq!(epoch, 0, "existing stream tables receive an initial epoch");
    db.execute("CREATE TABLE upgrade_vectors (id int PRIMARY KEY, embedding vector(3))")
        .await;
    db.execute("INSERT INTO upgrade_vectors VALUES (1, '[1,0,0]')")
        .await;
    let init_sql: Option<String> = sqlx::query_scalar("SELECT pgtrickle._centroid_initialization_sql('SELECT avg(embedding) AS centroid FROM upgrade_vectors')")
        .fetch_one(&db.pool).await.expect("generate upgraded centroid initialization query");
    let init_sql = init_sql.expect("upgrade must install initialization query generation");
    let sql = format!(
        "SELECT centroid::real[], __pgt_group_count, __pgt_centroid_state FROM ({init_sql}) AS initialized"
    );
    let initialized: (Vec<f32>, i64, Vec<f64>) = sqlx::query_as(sqlx::AssertSqlSafe(sql.as_str()))
        .fetch_one(&db.pool)
        .await
        .expect("execute upgraded centroid initialization");
    assert_eq!(
        initialized,
        (
            vec![1.0, 0.0, 0.0],
            1,
            vec![1.0, 1.0, 0.0, 1.0, 0.0, 0.0, 1.0, 0.0, 0.0]
        )
    );
    let staged: Option<String> = db.query_scalar("SELECT pgtrickle._centroid_staging_sql('SELECT avg(embedding) AS centroid FROM upgrade_vectors')").await;
    assert!(
        staged.is_some(),
        "upgrade must install centroid staging generation"
    );
    db.execute_seq(&["SET pg_trickle.enable_vector_agg = on", "SELECT pgtrickle.create_stream_table('upgrade_centroid', $$SELECT avg(embedding) AS centroid FROM upgrade_vectors$$, '1h', 'DIFFERENTIAL')"]).await;
    db.execute_seq(&[
        "CREATE ROLE upgraded_centroid_owner NOLOGIN",
        "GRANT USAGE ON SCHEMA pgtrickle TO upgraded_centroid_owner",
        "GRANT EXECUTE ON FUNCTION pgtrickle._centroid_stage_state(oid) TO upgraded_centroid_owner",
        "GRANT EXECUTE ON FUNCTION pgtrickle._centroid_prepare_state(oid) TO upgraded_centroid_owner",
        "GRANT EXECUTE ON FUNCTION pgtrickle._centroid_candidate_sql(oid, text, text) TO upgraded_centroid_owner",
        "GRANT EXECUTE ON FUNCTION pgtrickle._centroid_stage_delta(oid, text, text) TO upgraded_centroid_owner",
        "GRANT EXECUTE ON FUNCTION pgtrickle._centroid_stage_candidates(oid, text, text) TO upgraded_centroid_owner",
        "GRANT SELECT ON upgrade_vectors TO upgraded_centroid_owner",
        "ALTER TABLE upgrade_centroid OWNER TO upgraded_centroid_owner",
    ])
    .await;
    let frontier: String = db.query_scalar("SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_relid = 'upgrade_centroid'::regclass").await;
    let mut staging_tx = db.pool.begin().await.expect("begin upgraded staging");
    sqlx::query("SET LOCAL ROLE upgraded_centroid_owner")
        .execute(&mut *staging_tx)
        .await
        .expect("set upgraded stream owner role");
    let staged: String = sqlx::query_scalar(
        "SELECT pgtrickle._centroid_stage_state('upgrade_centroid'::regclass::oid)",
    )
    .fetch_one(&mut *staging_tx)
    .await
    .expect("stage upgraded centroid");
    let sql = format!("SELECT count(*)::bigint FROM {staged}");
    let count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(sql.as_str()))
        .fetch_one(&mut *staging_tx)
        .await
        .expect("read upgraded stage");
    assert_eq!(count, 1);
    let prepared: String = sqlx::query_scalar(
        "SELECT pgtrickle._centroid_prepare_state('upgrade_centroid'::regclass::oid)",
    )
    .fetch_one(&mut *staging_tx)
    .await
    .expect("prepare upgraded centroid state");
    let sql = format!("SELECT count(*)::bigint FROM {prepared}");
    let groups: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(sql.as_str()))
        .fetch_one(&mut *staging_tx)
        .await
        .expect("read prepared upgraded centroid snapshot");
    assert_eq!(groups, 1);
    let candidate_sql: String = sqlx::query_scalar(
        "SELECT pgtrickle._centroid_candidate_sql('upgrade_centroid'::regclass::oid, $1, $1)",
    )
    .bind(&frontier)
    .fetch_one(&mut *staging_tx)
    .await
    .expect("generate upgraded centroid candidates");
    assert!(candidate_sql.contains("_centroid_check_count"));
    let delta_stage: String = sqlx::query_scalar(
        "SELECT pgtrickle._centroid_stage_delta('upgrade_centroid'::regclass::oid, $1, $1)",
    )
    .bind(&frontier)
    .fetch_one(&mut *staging_tx)
    .await
    .expect("stage upgraded centroid delta");
    let sql = format!("SELECT count(*)::bigint FROM {delta_stage}");
    let delta_count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(sql.as_str()))
        .fetch_one(&mut *staging_tx)
        .await
        .expect("read upgraded centroid delta");
    assert_eq!(delta_count, 0);
    let error = sqlx::query_scalar::<_, String>(
        "SELECT pgtrickle._centroid_stage_candidates('upgrade_centroid'::regclass::oid, $1, $1)",
    )
    .bind(&frontier)
    .fetch_one(&mut *staging_tx)
    .await
    .expect_err("unbound upgraded centroid state must be rejected");
    assert!(
        error
            .to_string()
            .contains("not bound to the current frontier")
    );
    staging_tx
        .rollback()
        .await
        .expect("rollback upgraded stage");
    let delta_sql: String = db.query_scalar("SELECT pgtrickle._centroid_delta_sql('upgrade_centroid'::regclass::oid, frontier::text, frontier::text) FROM pgtrickle.pgt_stream_tables WHERE pgt_relid = 'upgrade_centroid'::regclass").await;
    assert!(
        delta_sql.contains("__pgt_centroid_delta"),
        "upgrade must install signed centroid delta generation"
    );
    let state_count: i64 = db
        .query_scalar("SELECT count(*) FROM pgtrickle.pgt_centroid_states")
        .await;
    assert_eq!(
        state_count, 0,
        "upgraded state must roll back with the transaction"
    );
    db.execute("SELECT * FROM pgtrickle.embedding_stream_table('upgrade_l2', 'upgrade_vectors', 'embedding', NULL, '1m', 'hnsw', false)").await;
    db.execute("SELECT * FROM pgtrickle.embedding_stream_table_v2('upgrade_cosine', 'upgrade_vectors', 'embedding', 'cosine')").await;
    let valid: i64 = db.query_scalar("SELECT count(*) FROM pg_index i JOIN pg_opclass op ON op.oid=i.indclass[0] WHERE i.indrelid IN ('upgrade_l2'::regclass, 'upgrade_cosine'::regclass) AND i.indisready AND i.indisvalid AND op.opcname IN ('vector_l2_ops','vector_cosine_ops')").await;
    assert_eq!(valid, 2);
    let request: i64 = db.query_scalar("SELECT pgtrickle.request_ann_maintenance('upgrade_cosine'::regclass::oid, \
        (SELECT i.indexrelid FROM pg_index i JOIN pg_opclass op ON op.oid = i.indclass[0] \
         WHERE i.indrelid = 'upgrade_cosine'::regclass AND op.opcname = 'vector_cosine_ops' LIMIT 1))").await;
    assert!(request > 0);
    let mut worker = db.pool.acquire().await.expect("upgraded worker session");
    sqlx::query("SELECT pgtrickle.claim_ann_maintenance($1)")
        .bind(request)
        .execute(&mut *worker)
        .await
        .expect("claim on upgraded catalog");
    sqlx::query("SELECT pgtrickle.finish_ann_maintenance($1, false, 'test failure')")
        .bind(request)
        .execute(&mut *worker)
        .await
        .expect("release upgraded claim");
    let failed: bool = db.query_scalar("SELECT (v->>'maintenance_failed')::boolean AND v->>'maintenance_stale' = 'false' AND v->>'maintenance_error' = 'test failure' FROM pgtrickle.vector_stream_status_v2() v WHERE v->>'table' = 'upgrade_cosine' LIMIT 1").await;
    assert!(failed, "upgraded diagnostics report failed maintenance");
    let status: serde_json::Value =
        sqlx::query_scalar("SELECT pgtrickle.cancel_ann_maintenance($1)")
            .bind(request)
            .fetch_one(&mut *worker)
            .await
            .expect("cancel on upgraded catalog");
    assert_eq!(status["state"], "CANCELLED");
    db.execute("UPDATE pgtrickle.pgt_ann_maintenance_claims SET next_eligible_at = clock_timestamp() - interval '1 second'").await;
    let reopened: i64 = db.query_scalar("SELECT pgtrickle.request_ann_maintenance('upgrade_cosine'::regclass::oid, \
        (SELECT i.indexrelid FROM pg_index i JOIN pg_opclass op ON op.oid = i.indclass[0] \
         WHERE i.indrelid = 'upgrade_cosine'::regclass AND op.opcname = 'vector_cosine_ops' LIMIT 1))").await;
    assert_eq!(request, reopened);
    let claim: serde_json::Value = sqlx::query_scalar("SELECT pgtrickle.claim_ann_maintenance($1)")
        .bind(request)
        .fetch_one(&mut *worker)
        .await
        .expect("claim upgraded request");
    let reindex: String = db.query_scalar("SELECT format('REINDEX INDEX CONCURRENTLY %I.%I', n.nspname, c.relname) \
        FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid JOIN pg_namespace n ON n.oid=c.relnamespace \
        JOIN pg_opclass op ON op.oid=i.indclass[0] WHERE i.indrelid='upgrade_cosine'::regclass AND op.opcname='vector_cosine_ops' LIMIT 1").await;
    // The statement uses catalog identifiers quoted by PostgreSQL's format(%I).
    sqlx::query(sqlx::AssertSqlSafe(reindex.as_str()))
        .execute(&mut *worker)
        .await
        .expect("rebuild upgraded index");
    sqlx::query("SELECT pgtrickle.finish_ann_maintenance($1, true, '')")
        .bind(request)
        .execute(&mut *worker)
        .await
        .expect("report upgraded coverage");
    let covered: serde_json::Value =
        sqlx::query_scalar("SELECT pgtrickle.ann_maintenance_request($1)")
            .bind(request)
            .fetch_one(&db.pool)
            .await
            .expect("inspect upgraded coverage");
    assert_eq!(covered["reported_covered_epoch"], claim["claim_epoch"]);
    assert!(covered["reported_covered_epoch"].is_number());
    let replacement: i64 = db.query_scalar("SELECT i.indexrelid::bigint FROM pg_index i JOIN pg_opclass op ON op.oid=i.indclass[0] WHERE i.indrelid='upgrade_cosine'::regclass AND op.opcname='vector_cosine_ops' LIMIT 1").await;
    let (generation, operations): (i64, i64) = sqlx::query_as("SELECT ann_churn_generation, ann_churn_operations FROM pgtrickle.pgt_stream_tables WHERE pgt_name='upgrade_cosine'")
        .fetch_one(&db.pool).await.expect("read upgraded estimate watermark");
    let decision: serde_json::Value = sqlx::query_scalar("SELECT pgtrickle.request_ann_maintenance_if_needed('upgrade_cosine'::regclass::oid, $1::bigint::oid, 10, $2, $3)")
        .bind(replacement).bind(generation).bind(operations).fetch_one(&db.pool).await.expect("check upgraded threshold");
    assert_eq!(decision["decision"], "cooldown");
    db.execute("CREATE ROLE upgrade_ann_unprivileged NOLOGIN")
        .await;
    let private: bool = db.query_scalar("SELECT NOT has_function_privilege('upgrade_ann_unprivileged', 'pgtrickle.request_ann_maintenance(oid,oid)', 'EXECUTE') \
        AND NOT has_function_privilege('upgrade_ann_unprivileged', 'pgtrickle.request_ann_maintenance_if_needed(oid,oid,bigint,bigint,bigint)', 'EXECUTE') \
        AND NOT has_function_privilege('upgrade_ann_unprivileged', 'pgtrickle.ann_maintenance_request(bigint)', 'EXECUTE') \
        AND NOT has_function_privilege('upgrade_ann_unprivileged', 'pgtrickle.cancel_ann_maintenance(bigint)', 'EXECUTE') \
        AND NOT has_function_privilege('upgrade_ann_unprivileged', 'pgtrickle.claim_ann_maintenance(bigint)', 'EXECUTE') \
        AND NOT has_function_privilege('upgrade_ann_unprivileged', 'pgtrickle.finish_ann_maintenance(bigint,boolean,text)', 'EXECUTE')").await;
    assert!(
        private,
        "upgrade must revoke PUBLIC access to the intent APIs"
    );
    let diagnostics: i64 = db.query_scalar("SELECT count(*) FROM pgtrickle.ann_index_status_v2() v WHERE v->>'table' IN ('upgrade_l2', 'upgrade_cosine') AND v->>'valid' = 'true'").await;
    assert_eq!(diagnostics, 2);
}

#[tokio::test]
#[ignore]
async fn test_upgrade_scheduler_failure_marker_from_01084() {
    if std::env::var("PGS_UPGRADE_FROM").as_deref() != Ok("0.108.4") {
        return;
    }
    let db = E2eDb::new_without_extension().await;
    db.execute("CREATE EXTENSION pg_trickle VERSION '0.108.4' CASCADE")
        .await;
    db.execute("INSERT INTO pgtrickle.pgt_scheduler_jobs (dag_version, unit_key, unit_kind, member_pgt_ids, root_pgt_id, status, scheduler_pid) VALUES (1, 'legacy', 'singleton', ARRAY[1]::bigint[], 1, 'PERMANENT_FAILED', 1)").await;
    db.execute("ALTER EXTENSION pg_trickle UPDATE TO '0.109.0'")
        .await;
    let recorded: bool = db.query_scalar("SELECT member_failure_recorded FROM pgtrickle.pgt_scheduler_jobs WHERE unit_key = 'legacy'").await;
    assert!(!recorded, "old failures retain the scheduler safety net");
}

#[cfg(not(feature = "light-e2e"))]
#[tokio::test]
#[ignore]
async fn test_upgrade_preserves_existing_vector_expression_index() {
    if std::env::var("PGS_UPGRADE_FROM").as_deref() != Ok("0.108.3")
        || std::env::var("PGS_UPGRADE_TO").as_deref() != Ok(CURRENT_PG_TRICKLE_VERSION)
    {
        return;
    }
    let mut db = E2eDb::new_dedicated().await;
    install_historical(&mut db, false).await;
    db.execute("CREATE EXTENSION vector").await;
    db.execute("CREATE EXTENSION pg_trickle VERSION '0.108.3' CASCADE")
        .await;
    db.execute("CREATE TABLE upgrade_index_src (id int PRIMARY KEY, embedding vector(3))")
        .await;
    db.execute("INSERT INTO upgrade_index_src VALUES (1, '[1,0,0]'), (2, '[0,1,0]')")
        .await;
    db.create_st(
        "upgrade_index_st",
        "SELECT id, embedding FROM upgrade_index_src",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.execute("CREATE INDEX upgrade_existing_ann ON upgrade_index_st USING hnsw ((embedding::vector(3)) vector_l2_ops)").await;

    async fn index_state(db: &E2eDb) -> serde_json::Value {
        db.query_scalar(
            r#"
                SELECT jsonb_build_object(
                    'index_oid', idx.oid::bigint,
                    'filenode', pg_relation_filenode(idx.oid)::bigint,
                    'definition', pg_get_indexdef(idx.oid),
                    'access_method', am.amname,
                    'operator_class', format('%I.%I', opn.nspname, op.opcname),
                    'vector_column_type', format_type(a.atttypid, a.atttypmod),
                    'valid', i.indisvalid, 'ready', i.indisready, 'live', i.indislive
                )
                FROM pg_class idx
                JOIN pg_index i ON i.indexrelid = idx.oid
                JOIN pg_am am ON am.oid = idx.relam
                JOIN pg_opclass op ON op.oid = i.indclass[0]
                JOIN pg_namespace opn ON opn.oid = op.opcnamespace
                JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attname = 'embedding'
                WHERE idx.oid = 'upgrade_existing_ann'::regclass
            "#,
        )
        .await
    }

    fn assert_index_contract(expected: &serde_json::Value, actual: &serde_json::Value) {
        for field in [
            "index_oid",
            "definition",
            "access_method",
            "operator_class",
            "vector_column_type",
        ] {
            assert_eq!(expected[field], actual[field], "ANN index {field} changed");
        }
        for field in ["valid", "ready", "live"] {
            assert_eq!(expected[field], true, "ANN index was not {field}");
            assert_eq!(actual[field], true, "ANN index is not {field}");
        }
    }

    async fn assert_indexed_search(db: &E2eDb, vector: &str, expected_id: i32) {
        let mut tx = db.pool.begin().await.expect("begin ANN plan check");
        sqlx::query("SET LOCAL enable_seqscan = off")
            .execute(&mut *tx)
            .await
            .expect("force ANN index eligibility");
        let plan: serde_json::Value = sqlx::query_scalar(
            r#"
                EXPLAIN (FORMAT JSON)
                SELECT id FROM upgrade_index_st
                ORDER BY (embedding::vector(3)) <-> $1::vector
                LIMIT 1
            "#,
        )
        .bind(vector)
        .fetch_one(&mut *tx)
        .await
        .expect("explain vector search");
        assert!(
            plan.to_string().contains("upgrade_existing_ann"),
            "pre-existing ANN index must remain planner-eligible: {plan}"
        );
        let nearest: i32 = sqlx::query_scalar(
            r#"
                SELECT id FROM upgrade_index_st
                ORDER BY (embedding::vector(3)) <-> $1::vector
                LIMIT 1
            "#,
        )
        .bind(vector)
        .fetch_one(&mut *tx)
        .await
        .expect("run indexed vector search");
        assert_eq!(nearest, expected_id, "indexed vector search result changed");
        tx.rollback().await.expect("end ANN plan check");
    }

    let before_migration = index_state(&db).await;
    assert_eq!(before_migration["access_method"], "hnsw");
    assert_eq!(before_migration["operator_class"], "public.vector_l2_ops");
    assert_eq!(before_migration["vector_column_type"], "vector(3)");
    assert_indexed_search(&db, "[1,0,0]", 1).await;
    db.assert_st_matches_query(
        "upgrade_index_st",
        "SELECT id, embedding FROM upgrade_index_src",
    )
    .await;
    install_candidate(&mut db, true).await;
    db.execute(UPDATE_TO_CURRENT).await;

    // Migration itself must preserve the live index file. Recovery is a
    // separate authorized operation and may rebuild it while preserving the
    // logical index contract.
    let after_migration = index_state(&db).await;
    assert_index_contract(&before_migration, &after_migration);
    assert_eq!(
        before_migration["filenode"], after_migration["filenode"],
        "extension migration must preserve the existing ANN index filenode"
    );
    assert_indexed_search(&db, "[1,0,0]", 1).await;
    db.assert_st_matches_query(
        "upgrade_index_st",
        "SELECT id, embedding FROM upgrade_index_src",
    )
    .await;

    let stale_request: i64 = db
        .query_scalar(
            "SELECT pgtrickle.request_ann_maintenance(\
                'upgrade_index_st'::regclass::oid, 'upgrade_existing_ann'::regclass::oid)",
        )
        .await;
    let requested_filenode: i64 = sqlx::query_scalar(
        "SELECT index_filenode::bigint FROM pgtrickle.pgt_ann_maintenance_requests \
         WHERE request_id = $1",
    )
    .bind(stale_request)
    .fetch_one(&db.pool)
    .await
    .expect("read requested index incarnation");
    assert_eq!(
        after_migration["filenode"].as_i64(),
        Some(requested_filenode),
        "maintenance request must bind to the post-migration physical index"
    );

    let (previous, legacy_unbound): (i64, bool) = sqlx::query_as(
        "SELECT max(h.refresh_id), bool_and(h.contract_generation IS NULL) \
         FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
         WHERE s.pgt_name='upgrade_index_st'",
    )
    .fetch_one(&db.pool)
    .await
    .expect("inspect pre-upgrade history");
    assert!(
        legacy_unbound,
        "migration must leave pre-upgrade history unbound"
    );

    // Hold the per-stream scheduler barrier across both explicit refreshes.
    // pause_scheduler drains admitted jobs before returning; resume_all only
    // releases the upgrade's global capture gate and leaves this node paused.
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['public.upgrade_index_st'])")
        .await;
    db.execute("SELECT pgtrickle.resume_all()").await;
    let active_jobs: i64 = db
        .query_scalar(
            r#"
                SELECT count(*) FROM pgtrickle.pgt_scheduler_jobs j
                JOIN pgtrickle.pgt_stream_tables s ON j.member_pgt_ids && ARRAY[s.pgt_id]
                WHERE s.pgt_name = 'upgrade_index_st' AND j.status IN ('QUEUED', 'RUNNING')
            "#,
        )
        .await;
    assert_eq!(
        active_jobs, 0,
        "scheduler pause must drain this stream table"
    );
    let after_resume: i64 = db
        .query_scalar(
            r#"
                SELECT COALESCE(max(h.refresh_id), 0)
                FROM pgtrickle.pgt_refresh_history h
                JOIN pgtrickle.pgt_stream_tables s USING (pgt_id)
                WHERE s.pgt_name = 'upgrade_index_st'
            "#,
        )
        .await;
    assert_eq!(
        after_resume, previous,
        "scheduler must not recover or maintain the stream table before the explicit refresh"
    );

    db.execute("UPDATE upgrade_index_src SET embedding='[0,0,1]' WHERE id=2")
        .await;
    let before_reinitialize = index_state(&db).await;
    assert_index_contract(&after_migration, &before_reinitialize);
    assert_eq!(
        after_migration["filenode"], before_reinitialize["filenode"],
        "source-only writes must not replace the stream table's ANN index"
    );
    db.execute_seq(&[
        "SET pg_trickle.refresh_strategy = 'differential'",
        "SET pg_trickle.differential_max_change_ratio = 0",
        "SELECT pgtrickle.refresh_stream_table('upgrade_index_st')",
    ])
    .await;
    let (recovery_id, action, status, strategy, mode, needs_reinit): (
        i64,
        String,
        String,
        String,
        String,
        bool,
    ) = sqlx::query_as(
        "SELECT h.refresh_id, h.action, h.status, h.merge_strategy_used, \
                s.effective_refresh_mode, s.needs_reinit \
         FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
         WHERE s.pgt_name='upgrade_index_st' ORDER BY h.refresh_id DESC LIMIT 1",
    )
    .fetch_one(&db.pool)
    .await
    .expect("inspect protected upgrade recovery");
    assert!(recovery_id > previous, "upgrade recovery did not complete");
    assert_eq!(
        (
            action.as_str(),
            status.as_str(),
            strategy.as_str(),
            mode.as_str(),
            needs_reinit
        ),
        ("REINITIALIZE", "COMPLETED", "FULL", "FULL", false),
        "legacy upgrade state must be protected before differential maintenance"
    );
    let baseline_equal: bool = db.query_scalar("SELECT NOT EXISTS ((SELECT id, embedding FROM upgrade_index_st EXCEPT ALL SELECT id, embedding FROM upgrade_index_src) UNION ALL (SELECT id, embedding FROM upgrade_index_src EXCEPT ALL SELECT id, embedding FROM upgrade_index_st))").await;
    assert!(
        baseline_equal,
        "protected upgrade recovery must match the source"
    );

    let after_reinitialize = index_state(&db).await;
    assert_index_contract(&after_migration, &after_reinitialize);
    assert_ne!(
        after_migration["filenode"], after_reinitialize["filenode"],
        "the protected REINITIALIZE must be the operation that rewrites the index"
    );
    assert_indexed_search(&db, "[0,0,1]", 2).await;
    db.assert_st_matches_query(
        "upgrade_index_st",
        "SELECT id, embedding FROM upgrade_index_src",
    )
    .await;

    let stale_status: serde_json::Value =
        sqlx::query_scalar("SELECT pgtrickle.ann_maintenance_request($1)")
            .bind(stale_request)
            .fetch_one(&db.pool)
            .await
            .expect("inspect maintenance intent after physical index replacement");
    assert_eq!(stale_status["identity_current"], false);
    let stale_claim =
        sqlx::query_scalar::<_, serde_json::Value>("SELECT pgtrickle.claim_ann_maintenance($1)")
            .bind(stale_request)
            .fetch_one(&db.pool)
            .await;
    assert!(
        stale_claim.is_err(),
        "a stale index-incarnation request must not claim the replacement index"
    );
    let (request_state, claim_count): (String, i64) = sqlx::query_as(
        r#"
            SELECT r.state, count(c.request_id)
            FROM pgtrickle.pgt_ann_maintenance_requests r
            LEFT JOIN pgtrickle.pgt_ann_maintenance_claims c ON c.request_id = r.request_id
            WHERE r.request_id = $1
            GROUP BY r.state
        "#,
    )
    .bind(stale_request)
    .fetch_one(&db.pool)
    .await
    .expect("verify stale request remains unclaimed");
    assert_eq!((request_state.as_str(), claim_count), ("REQUESTED", 0));

    db.execute_seq(&[
        "SET pg_trickle.refresh_strategy = 'differential'",
        "SET pg_trickle.differential_max_change_ratio = 0",
        "UPDATE upgrade_index_src SET embedding='[0,0,2]' WHERE id=2",
        "SELECT pgtrickle.refresh_stream_table('upgrade_index_st')",
    ])
    .await;
    let (refresh_id, action, status, was_full_fallback, contract_matches): (
        i64,
        String,
        String,
        bool,
        bool,
    ) = sqlx::query_as(
        "SELECT h.refresh_id, h.action, h.status, h.was_full_fallback, \
                h.contract_generation = s.contract_generation \
         FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
         WHERE s.pgt_name='upgrade_index_st' ORDER BY h.refresh_id DESC LIMIT 1",
    )
    .fetch_one(&db.pool)
    .await
    .expect("inspect post-recovery differential refresh");
    assert_eq!(
        (
            refresh_id > recovery_id,
            action.as_str(),
            status.as_str(),
            was_full_fallback,
            contract_matches
        ),
        (true, "DIFFERENTIAL", "COMPLETED", false, true),
        "upgraded stream must catch up differentially after protected recovery"
    );
    let after_differential = index_state(&db).await;
    assert_index_contract(&after_reinitialize, &after_differential);
    assert_eq!(
        after_reinitialize["filenode"], after_differential["filenode"],
        "ordinary differential maintenance must preserve the rebuilt index filenode"
    );
    println!(
        "ANN upgrade filenodes: before migration={}, after migration={}, after protected REINITIALIZE={}, after differential={}",
        before_migration["filenode"],
        after_migration["filenode"],
        after_reinitialize["filenode"],
        after_differential["filenode"],
    );
    let equal: bool = db.query_scalar("SELECT NOT EXISTS ((SELECT id, embedding FROM upgrade_index_st EXCEPT ALL SELECT id, embedding FROM upgrade_index_src) UNION ALL (SELECT id, embedding FROM upgrade_index_src EXCEPT ALL SELECT id, embedding FROM upgrade_index_st))").await;
    assert!(equal, "upgraded stream must match the source");
    assert_indexed_search(&db, "[0,0,2]", 2).await;
    db.assert_st_matches_query(
        "upgrade_index_st",
        "SELECT id, embedding FROM upgrade_index_src",
    )
    .await;
}

/// A real catalog upgrade must leave old join history unbound so it cannot
/// authorize reuse of a baseline whose legacy source topology is unknown.
#[cfg(not(feature = "light-e2e"))]
#[tokio::test]
#[ignore]
async fn test_upgrade_v1083_rowwise_keyless_join_reconciles_legacy_baseline() {
    if std::env::var("PGS_UPGRADE_FROM").as_deref() != Ok("0.108.3")
        || std::env::var("PGS_UPGRADE_TO").as_deref() != Ok(CURRENT_PG_TRICKLE_VERSION)
    {
        return;
    }

    async fn assert_row_images_match_query(db: &E2eDb, query: &str) {
        let comparison = format!(
            "WITH actual AS (\
                 SELECT pg_catalog.record_send(ROW(id, value, label)) AS image \
                 FROM upgrade_rowwise_st\
             ), expected AS (\
                 SELECT pg_catalog.record_send(ROW(id, value, label)) AS image \
                 FROM ({query}) q\
             ) \
             SELECT NOT EXISTS (\
                 (SELECT image FROM actual EXCEPT ALL SELECT image FROM expected) \
                 UNION ALL \
                 (SELECT image FROM expected EXCEPT ALL SELECT image FROM actual)\
             )"
        );
        let equal: bool = db.query_scalar(&comparison).await;
        assert!(
            equal,
            "row images and multiplicity must match the defining query"
        );
    }

    async fn refresh_with_policy(db: &E2eDb, policy: &str) -> Result<(), sqlx::Error> {
        sqlx::query(
            "SELECT * FROM pgtrickle.refresh_graph_strict(\
                 ARRAY['public.upgrade_rowwise_st'::regclass], \
                 (SELECT graph_digest FROM pgtrickle.graph_contract(\
                     ARRAY['public.upgrade_rowwise_st'::regclass])), $1)",
        )
        .bind(policy)
        .execute(&db.pool)
        .await
        .map(|_| ())
    }

    async fn source_frontier_advanced(db: &E2eDb, previous: &str) -> bool {
        sqlx::query_scalar(
            "SELECT COALESCE(\
                 (frontier->'sources'->('upgrade_rowwise_right'::regclass::oid::text)\
                     ->>'lsn')::pg_lsn > \
                 (($1::jsonb)->'sources'\
                     ->('upgrade_rowwise_right'::regclass::oid::text)->>'lsn')::pg_lsn, \
                 false) \
             FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_name = 'upgrade_rowwise_st'",
        )
        .bind(previous)
        .fetch_one(&db.pool)
        .await
        .expect("compare upgraded source frontier")
    }

    async fn latest_refresh_state(
        db: &E2eDb,
    ) -> (
        i64,
        String,
        String,
        String,
        bool,
        String,
        String,
        Option<i64>,
        i64,
        bool,
    ) {
        sqlx::query_as(
            "SELECT h.refresh_id, h.action, h.status, h.merge_strategy_used, \
                    h.was_full_fallback, s.requested_refresh_mode, \
                    s.effective_refresh_mode, h.contract_generation, s.contract_generation, \
                    h.plan_identity = s.defining_query_hash \
             FROM pgtrickle.pgt_refresh_history h \
             JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
             WHERE s.pgt_name = 'upgrade_rowwise_st' \
             ORDER BY h.refresh_id DESC LIMIT 1",
        )
        .fetch_one(&db.pool)
        .await
        .expect("read latest refresh state")
    }

    let mut db = E2eDb::new_dedicated().await;
    // The upgrade image disables the regular E2E image's initdb install.
    db.execute("DROP EXTENSION IF EXISTS pg_trickle CASCADE")
        .await;
    install_historical(&mut db, false).await;
    db.execute("CREATE EXTENSION pg_trickle VERSION '0.108.3' CASCADE")
        .await;
    let installed: bool = db
        .query_scalar("SELECT extversion = '0.108.3' AND pgtrickle.version() = extversion FROM pg_extension WHERE extname = 'pg_trickle'")
        .await;
    assert!(
        installed,
        "expected the published v0.108.3 binary and catalog"
    );
    db.execute_seq(&[
        "CREATE TABLE upgrade_rowwise_left (id INT NOT NULL, value INT NOT NULL)",
        "CREATE TABLE upgrade_rowwise_right (id INT NOT NULL, label TEXT NOT NULL)",
        "INSERT INTO upgrade_rowwise_left VALUES (1, 7), (1, 7), (2, 8)",
        "INSERT INTO upgrade_rowwise_right VALUES (1, 'old'), (2, 'untouched')",
        "SELECT pgtrickle.create_stream_table(\
             name => 'upgrade_rowwise_st', \
             query => 'SELECT l.id, l.value, r.label \
                      FROM upgrade_rowwise_left l \
                      JOIN upgrade_rowwise_right r ON r.id = l.id', \
             schedule => '1h', refresh_mode => 'DIFFERENTIAL', \
             initialize => false, orchestration_mode => 'EXTERNAL')",
    ])
    .await;
    let query = "SELECT l.id, l.value, r.label \
                 FROM upgrade_rowwise_left l \
                 JOIN upgrade_rowwise_right r ON r.id = l.id";
    refresh_identity_graph(&db, "upgrade_rowwise_st").await;
    assert_row_images_match_query(&db, query).await;
    let initial_rows: i64 = db
        .query_scalar("SELECT count(*) FROM upgrade_rowwise_st")
        .await;
    assert_eq!(
        initial_rows, 3,
        "initial FULL baseline preserves duplicates"
    );
    let initial_completed: bool = db
        .query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pgtrickle.pgt_refresh_history h \
         JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
         WHERE s.pgt_name = 'upgrade_rowwise_st' AND h.status = 'COMPLETED')",
        )
        .await;
    assert!(
        initial_completed,
        "old extension must establish a completed baseline"
    );
    let previous_frontier: String = db
        .query_scalar(
            "SELECT frontier::text FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_name = 'upgrade_rowwise_st'",
        )
        .await;
    // Legacy nullable provenance columns may have no default for recovery barriers.
    let left_source_oid = db.table_oid("upgrade_rowwise_left").await;
    let right_source_oid = db.table_oid("upgrade_rowwise_right").await;
    let left_buffer = db.change_buffer_table(i64::from(left_source_oid)).await;
    let right_buffer = db.change_buffer_table(i64::from(right_source_oid)).await;
    for buffer in [&left_buffer, &right_buffer] {
        db.execute(&format!(
            "ALTER TABLE {buffer} ALTER COLUMN source_xid DROP DEFAULT"
        ))
        .await;
    }

    install_candidate(&mut db, true).await;
    db.execute(UPDATE_TO_CURRENT).await;
    db.execute("SELECT pgtrickle.resume_all()").await;
    db.execute("SELECT pgtrickle.rebuild_cdc_triggers()").await;
    for buffer in [&left_buffer, &right_buffer] {
        let legacy_source_xid_shape: bool = sqlx::query_scalar(
            "SELECT EXISTS(\
                 SELECT 1 FROM pg_catalog.pg_attribute a \
                 WHERE a.attrelid = $1::regclass AND a.attname = 'source_xid' \
                   AND NOT a.attnotnull AND NOT a.atthasdef)",
        )
        .bind(buffer)
        .fetch_one(&db.pool)
        .await
        .expect("inspect migrated source_xid column");
        assert!(
            legacy_source_xid_shape,
            "legacy change buffer should regain nullable source_xid without a default"
        );
    }
    let legacy_topology_unknown: bool = sqlx::query_scalar(
        "SELECT bool_and(\
             NOT (d.column_snapshot ? 'source_kind') \
             AND NOT (d.column_snapshot ? 'is_hypertable') \
             AND NOT (d.column_snapshot ? 'partition_descendant_oids')) \
         FROM pgtrickle.pgt_dependencies d \
         JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
         WHERE s.pgt_name = 'upgrade_rowwise_st' AND d.source_type = 'TABLE'",
    )
    .fetch_one(&db.pool)
    .await
    .expect("inspect legacy topology metadata");
    assert!(
        legacy_topology_unknown,
        "the 0.108.3 source snapshots must route recovery through conservative CDC rebuild"
    );

    let (legacy_history_unbound, needs_reinit, previous_refresh_id): (bool, bool, i64) =
        sqlx::query_as(
            "SELECT count(h.refresh_id) > 0 AND bool_and(h.contract_generation IS NULL), \
                    s.needs_reinit, max(h.refresh_id) \
             FROM pgtrickle.pgt_stream_tables s \
             LEFT JOIN pgtrickle.pgt_refresh_history h USING (pgt_id) \
             WHERE s.pgt_name = 'upgrade_rowwise_st' \
             GROUP BY s.needs_reinit",
        )
        .fetch_one(&db.pool)
        .await
        .expect("inspect upgraded rowwise baseline");
    assert!(
        legacy_history_unbound,
        "the real migration must leave old refreshes unbound"
    );
    assert!(
        !needs_reinit,
        "this non-aggregate join must reach history-based baseline invalidation"
    );

    let frontier_sql = "SELECT frontier::text FROM pgtrickle.pgt_stream_tables \
                        WHERE pgt_name = 'upgrade_rowwise_st'";
    sqlx::query("UPDATE upgrade_rowwise_right SET label = 'warm' WHERE id = 1")
        .execute(&db.pool)
        .await
        .expect("mutate source after upgrade");
    let change_buffer = db
        .change_buffer_table(db.table_oid("upgrade_rowwise_right").await as i64)
        .await;
    let pending_before_rejected_refresh: i64 = db
        .query_scalar(&format!("SELECT count(*) FROM {change_buffer}"))
        .await;
    assert!(
        pending_before_rejected_refresh > 0,
        "updated source CDC is pending"
    );
    let error = refresh_with_policy(&db, "ERROR")
        .await
        .expect_err("unproven legacy topology must reject implicit FULL recovery");
    assert!(error.to_string().contains("PGT_EXT_FULL_POLICY"), "{error}");
    let (frontier_after_rejection, needs_reinit_after_rejection): (String, bool) = sqlx::query_as(
        "SELECT frontier::text, needs_reinit FROM pgtrickle.pgt_stream_tables \
         WHERE pgt_name = 'upgrade_rowwise_st'",
    )
    .fetch_one(&db.pool)
    .await
    .expect("read state after policy rejection");
    assert_eq!(frontier_after_rejection, previous_frontier);
    assert!(!needs_reinit_after_rejection);
    let pending_after_rejected_refresh: i64 = db
        .query_scalar(&format!("SELECT count(*) FROM {change_buffer}"))
        .await;
    assert_eq!(
        pending_after_rejected_refresh,
        pending_before_rejected_refresh
    );

    refresh_with_policy(&db, "ALLOW")
        .await
        .expect("allow explicit protected upgrade recovery");
    let (
        recovery_id,
        recovery_action,
        recovery_status,
        recovery_strategy,
        recovery_fallback,
        requested_mode,
        effective_mode,
        recovery_generation,
        current_generation,
        recovery_plan_matches,
    ) = latest_refresh_state(&db).await;
    assert_eq!(
        (
            recovery_action.as_str(),
            recovery_status.as_str(),
            recovery_strategy.as_str(),
            recovery_fallback,
            requested_mode.as_str(),
            effective_mode.as_str(),
        ),
        (
            "REINITIALIZE",
            "COMPLETED",
            "FULL",
            false,
            "DIFFERENTIAL",
            "FULL"
        ),
        "legacy topology must recover through a protected FULL baseline"
    );
    assert!(
        recovery_id > previous_refresh_id,
        "recovery did not complete"
    );
    assert!(
        recovery_generation == Some(current_generation) && recovery_plan_matches,
        "protected recovery history must bind to the promoted query and topology contract"
    );
    assert_row_images_match_query(&db, query).await;
    assert!(
        source_frontier_advanced(&db, &previous_frontier).await,
        "protected recovery must advance the source frontier"
    );

    let recovery_state: (bool, String, String, i64, String) = sqlx::query_as(
        "SELECT s.needs_reinit, s.requested_refresh_mode, s.effective_refresh_mode, \
                s.contract_generation, string_agg(DISTINCT d.cdc_mode::text, ',') \
         FROM pgtrickle.pgt_stream_tables s \
         JOIN pgtrickle.pgt_dependencies d USING (pgt_id) \
         WHERE s.pgt_name = 'upgrade_rowwise_st' GROUP BY s.pgt_id",
    )
    .fetch_one(&db.pool)
    .await
    .expect("inspect state after protected recovery");
    assert_eq!(
        (
            recovery_state.0,
            recovery_state.1.as_str(),
            recovery_state.2.as_str(),
            recovery_state.3,
            recovery_state.4.as_str(),
        ),
        (false, "DIFFERENTIAL", "FULL", current_generation, "TRIGGER"),
        "protected FULL recovery must preserve the configured differential mode and trigger capture"
    );
    let mut pending_truncates = Vec::new();
    for table in ["upgrade_rowwise_left", "upgrade_rowwise_right"] {
        let oid = db.table_oid(table).await as i64;
        let buffer = db.change_buffer_table(oid).await;
        let frontier_lsn: String = sqlx::query_scalar(
            "SELECT (frontier->'sources'->$1)->>'lsn' FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_name = 'upgrade_rowwise_st'",
        )
        .bind(oid.to_string())
        .fetch_one(&db.pool)
        .await
        .expect("read source frontier LSN");
        let count_sql =
            format!("SELECT count(*) FROM {buffer} WHERE action = 'T' AND lsn > $1::pg_lsn");
        let count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(count_sql.as_str()))
            .bind(&frontier_lsn)
            .fetch_one(&db.pool)
            .await
            .expect("count post-frontier truncate barriers");
        pending_truncates.push((table, frontier_lsn, count));
    }
    assert!(
        pending_truncates.iter().all(|(_, _, count)| *count == 0),
        "protected recovery frontier must cover every capture discontinuity marker: {pending_truncates:?}"
    );

    let pre_maintenance_frontier: String = db.query_scalar(frontier_sql).await;
    sqlx::query("UPDATE upgrade_rowwise_right SET label = 'exact' WHERE id = 1")
        .execute(&db.pool)
        .await
        .expect("mutate source after reconciled baseline");
    refresh_with_policy(&db, "ERROR")
        .await
        .expect("ordinary maintenance after recovery must remain differential");
    let (
        first_maintenance_id,
        maintenance_action,
        maintenance_status,
        maintenance_strategy,
        was_full_fallback,
        maintenance_requested_mode,
        maintenance_effective_mode,
        maintenance_generation,
        current_generation,
        maintenance_plan_matches,
    ) = latest_refresh_state(&db).await;
    assert_eq!(
        (
            maintenance_action.as_str(),
            maintenance_status.as_str(),
            maintenance_strategy.as_str(),
            was_full_fallback,
            maintenance_requested_mode.as_str(),
            maintenance_effective_mode.as_str(),
            maintenance_generation,
        ),
        (
            "DIFFERENTIAL",
            "COMPLETED",
            "explicit_dml_exact_join",
            false,
            "DIFFERENTIAL",
            "DIFFERENTIAL",
            Some(current_generation),
        ),
        "the protected baseline must permit exact keyless join maintenance"
    );
    assert!(maintenance_plan_matches);
    assert!(first_maintenance_id > recovery_id);
    assert_row_images_match_query(&db, query).await;
    let first_maintenance_frontier: String = db.query_scalar(frontier_sql).await;

    sqlx::query("UPDATE upgrade_rowwise_right SET label = 'resumed' WHERE id = 1")
        .execute(&db.pool)
        .await
        .expect("mutate source after differential reconciliation");
    refresh_with_policy(&db, "ERROR")
        .await
        .expect("exact join maintenance must remain differential");
    let (
        second_maintenance_id,
        action,
        status,
        strategy,
        was_full_fallback,
        requested_mode,
        effective_mode,
        history_generation,
        current_generation,
        history_plan_matches,
    ) = latest_refresh_state(&db).await;
    assert_eq!(
        (
            action.as_str(),
            status.as_str(),
            strategy.as_str(),
            was_full_fallback,
            requested_mode.as_str(),
            effective_mode.as_str(),
            history_generation,
        ),
        (
            "DIFFERENTIAL",
            "COMPLETED",
            "explicit_dml_exact_join",
            false,
            "DIFFERENTIAL",
            "DIFFERENTIAL",
            Some(current_generation),
        ),
        "exact keyless join maintenance must use the current reconciled generation"
    );
    assert!(second_maintenance_id > first_maintenance_id);
    assert!(history_plan_matches);
    assert_row_images_match_query(&db, query).await;
    assert!(
        source_frontier_advanced(&db, &pre_maintenance_frontier).await,
        "differential refresh must advance the source frontier"
    );
    assert!(
        source_frontier_advanced(&db, &first_maintenance_frontier).await,
        "exact join refresh must advance the source frontier"
    );
}

#[cfg(not(feature = "light-e2e"))]
#[tokio::test]
#[ignore]
async fn test_upgrade_distance_subscriptions_preserves_legacy_rows() {
    if std::env::var("PGS_UPGRADE_FROM").as_deref() != Ok("0.108.3")
        || std::env::var("PGS_UPGRADE_TO").as_deref() != Ok(CURRENT_PG_TRICKLE_VERSION)
    {
        return;
    }
    let mut db = E2eDb::new_dedicated().await;
    install_historical(&mut db, false).await;
    db.execute("CREATE EXTENSION vector").await;
    db.execute("CREATE EXTENSION pg_trickle VERSION '0.108.3' CASCADE")
        .await;
    db.execute(
        "CREATE TABLE upgrade_alert_src (id int PRIMARY KEY, embedding vector(3), bits bit(3))",
    )
    .await;
    db.create_st(
        "upgrade_alert_st",
        "SELECT id, embedding, bits FROM upgrade_alert_src",
        "1m",
        "DIFFERENTIAL",
    )
    .await;
    db.execute("INSERT INTO pgtrickle.pgt_distance_subscriptions(stream_table,channel,vector_column,query_vector,op,threshold) VALUES ('public.upgrade_alert_st','known','embedding','[1,0,0]','<->',0.5), ('missing.legacy','unresolved','embedding','[1,0,0]','<->',0.5), ('public.upgrade_alert_st','legacy_bits','bits','101','<<->>',1)").await;
    install_candidate(&mut db, true).await;
    db.execute(UPDATE_TO_CURRENT).await;
    db.execute("SELECT pgtrickle.resume_all()").await;
    let bound: i64 = db.query_scalar("SELECT count(*) FROM pgtrickle.pgt_distance_subscriptions WHERE pgt_id=(SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name='upgrade_alert_st')").await;
    let unresolved: i64 = db.query_scalar("SELECT count(*) FROM pgtrickle.pgt_distance_subscriptions WHERE stream_table='missing.legacy' AND pgt_id IS NULL").await;
    assert_eq!(bound, 0);
    assert_eq!(unresolved, 1);
    db.execute("SELECT pgtrickle.subscribe_distance('upgrade_alert_st','known','embedding','[1,0,0]','<->',0.5)").await;
    db.execute("SELECT pgtrickle.subscribe_distance('upgrade_alert_st','legacy_bits','bits','101','<~>',1)").await;
    let op: String = db
        .query_scalar(
            "SELECT op FROM pgtrickle.pgt_distance_subscriptions WHERE channel='legacy_bits'",
        )
        .await;
    assert_eq!(op, "<~>");
    db.drop_st("upgrade_alert_st").await;
    let remaining: i64 = db.query_scalar("SELECT count(*) FROM pgtrickle.pgt_distance_subscriptions WHERE channel IN ('known','legacy_bits')").await;
    assert_eq!(remaining, 0);
}

#[cfg(not(feature = "light-e2e"))]
#[tokio::test]
#[ignore]
async fn test_upgrade_ann_epoch_handles_old_catalog_and_rollback() {
    if std::env::var("PGS_UPGRADE_FROM").as_deref() != Ok("0.108.3")
        || std::env::var("PGS_UPGRADE_TO").as_deref() != Ok(CURRENT_PG_TRICKLE_VERSION)
    {
        return;
    }
    let mut db = E2eDb::new_dedicated().await;
    install_historical(&mut db, false).await;
    db.execute("CREATE EXTENSION pg_trickle VERSION '0.108.3' CASCADE")
        .await;
    db.execute("CREATE TABLE upgrade_epoch_source (id int PRIMARY KEY)")
        .await;
    db.create_st(
        "upgrade_epoch_stream",
        "SELECT id FROM upgrade_epoch_source",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.execute("CREATE TABLE upgrade_epoch_immediate_source (id int PRIMARY KEY)")
        .await;
    db.execute("INSERT INTO upgrade_epoch_immediate_source VALUES (1)")
        .await;
    db.execute("SELECT pgtrickle.create_stream_table('upgrade_epoch_immediate', 'SELECT id FROM upgrade_epoch_immediate_source', NULL, 'IMMEDIATE')").await;
    install_candidate(&mut db, true).await;
    let mut conn = db.pool.acquire().await.expect("acquire upgrade connection");
    sqlx::query("BEGIN")
        .execute(&mut *conn)
        .await
        .expect("begin upgrade");
    sqlx::query(UPDATE_TO_CURRENT)
        .execute(&mut *conn)
        .await
        .expect("upgrade in transaction");
    let upgraded_version: String =
        sqlx::query_scalar("SELECT extversion FROM pg_extension WHERE extname='pg_trickle'")
            .fetch_one(&mut *conn)
            .await
            .expect("read transactional extension version");
    assert_eq!(upgraded_version, CURRENT_PG_TRICKLE_VERSION);
    sqlx::query("ROLLBACK")
        .execute(&mut *conn)
        .await
        .expect("roll back upgrade");
    drop(conn);
    install_historical(&mut db, false).await;
    db.execute("SELECT pgtrickle.resume_all()").await;
    assert!(
        db.wait_for_scheduler(std::time::Duration::from_secs(30))
            .await,
        "historical scheduler did not restart after restoring the old binary"
    );
    let mut conn = db
        .pool
        .acquire()
        .await
        .expect("acquire historical connection");
    sqlx::query("INSERT INTO upgrade_epoch_immediate_source VALUES (2)")
        .execute(&mut *conn)
        .await
        .expect("immediate mutation works with the old catalog after rollback");
    sqlx::query("TRUNCATE upgrade_epoch_immediate_source")
        .execute(&mut *conn)
        .await
        .expect("immediate truncate works with the old catalog after rollback");
    sqlx::query("INSERT INTO upgrade_epoch_source VALUES (2)")
        .execute(&mut *conn)
        .await
        .expect("insert after rollback");
    sqlx::query("SELECT pgtrickle.refresh_stream_table('upgrade_epoch_stream')")
        .execute(&mut *conn)
        .await
        .expect("old catalog refreshes after historical binary restoration");
    drop(conn);
    let scheduler_pid: i32 = db
        .query_scalar("SELECT pid FROM pg_stat_activity WHERE backend_type='pg_trickle scheduler' AND datname=current_database()")
        .await;
    let scheduler_reload =
        format!("[{scheduler_pid}] INFO:  pg_trickle scheduler: SIGHUP processed");
    let scheduler_logs = || {
        let output = std::process::Command::new("docker")
            .args(["logs", db.container_id()])
            .output()
            .expect("read historical scheduler logs");
        String::from_utf8_lossy(&output.stderr).into_owned()
    };
    let reloads = scheduler_logs().matches(&scheduler_reload).count();
    db.execute("ALTER SYSTEM SET log_min_messages = 'info'")
        .await;
    db.execute("ALTER SYSTEM SET pg_trickle.enabled = 'off'")
        .await;
    db.execute("SELECT pg_reload_conf()").await;
    let mut paused = false;
    for _ in 0..150 {
        if scheduler_logs().matches(&scheduler_reload).count() > reloads {
            paused = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    assert!(
        paused,
        "historical scheduler did not reload the dispatch pause"
    );
    install_candidate(&mut db, true).await;
    let mut conn = db
        .pool
        .acquire()
        .await
        .expect("acquire candidate connection");
    sqlx::query(UPDATE_TO_CURRENT)
        .execute(&mut *conn)
        .await
        .expect("commit upgrade");
    sqlx::query("ALTER SYSTEM RESET pg_trickle.enabled")
        .execute(&mut *conn)
        .await
        .expect("restore scheduler configuration");
    sqlx::query("ALTER SYSTEM RESET log_min_messages")
        .execute(&mut *conn)
        .await
        .expect("restore logging configuration");
    sqlx::query("SELECT pg_reload_conf()")
        .execute(&mut *conn)
        .await
        .expect("reload scheduler configuration");
    sqlx::query("SELECT pgtrickle.resume_all()")
        .execute(&mut *conn)
        .await
        .expect("resume capture after upgrade");
    sqlx::query("BEGIN")
        .execute(&mut *conn)
        .await
        .expect("begin upgraded refresh transaction");
    sqlx::query("INSERT INTO upgrade_epoch_source VALUES (1)")
        .execute(&mut *conn)
        .await
        .expect("insert in upgraded transaction");
    sqlx::query("SELECT pgtrickle.refresh_stream_table('upgrade_epoch_stream')")
        .execute(&mut *conn)
        .await
        .expect("refresh in upgraded transaction");
    let epoch: i64 = sqlx::query_scalar("SELECT ann_refresh_epoch FROM pgtrickle.pgt_stream_tables WHERE pgt_name='upgrade_epoch_stream'")
        .fetch_one(&mut *conn).await.expect("read transactional refresh epoch");
    assert!(epoch > 0);
    sqlx::query("ROLLBACK")
        .execute(&mut *conn)
        .await
        .expect("roll back upgraded refresh transaction");
    let rolled_back: bool =
        sqlx::query_scalar("SELECT NOT EXISTS (SELECT 1 FROM upgrade_epoch_source WHERE id=1)")
            .fetch_one(&mut *conn)
            .await
            .expect("check source transaction rollback");
    assert!(rolled_back);
    sqlx::query("INSERT INTO upgrade_epoch_source VALUES (3)")
        .execute(&mut *conn)
        .await
        .expect("insert after upgrade");
    sqlx::query("SELECT pgtrickle.refresh_stream_table('upgrade_epoch_stream')")
        .execute(&mut *conn)
        .await
        .expect("refresh after upgrade");
    let epoch: i64 = sqlx::query_scalar("SELECT ann_refresh_epoch FROM pgtrickle.pgt_stream_tables WHERE pgt_name='upgrade_epoch_stream'").fetch_one(&mut *conn).await.expect("read final epoch");
    assert!(epoch > 0);
    let (action, strategy, mode, needs_reinit): (String, String, String, bool) = sqlx::query_as(
        "SELECT h.action, h.merge_strategy_used, s.effective_refresh_mode, s.needs_reinit \
         FROM pgtrickle.pgt_refresh_history h \
         JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
         WHERE s.pgt_name='upgrade_epoch_stream' AND h.status='COMPLETED' \
         ORDER BY h.refresh_id DESC LIMIT 1",
    )
    .fetch_one(&mut *conn)
    .await
    .expect("read protected upgrade recovery result");
    assert_eq!(
        (
            action.as_str(),
            strategy.as_str(),
            mode.as_str(),
            needs_reinit
        ),
        ("REINITIALIZE", "FULL", "FULL", false)
    );
    let exact: bool = sqlx::query_scalar(
        "SELECT (SELECT array_agg(id ORDER BY id) FROM upgrade_epoch_source) \
         IS NOT DISTINCT FROM (SELECT array_agg(id ORDER BY id) FROM upgrade_epoch_stream)",
    )
    .fetch_one(&mut *conn)
    .await
    .expect("compare upgraded source and stream table as multisets");
    assert!(
        exact,
        "protected upgrade recovery did not match source rows"
    );

    sqlx::query("INSERT INTO upgrade_epoch_source VALUES (4)")
        .execute(&mut *conn)
        .await
        .expect("insert after protected upgrade recovery");
    sqlx::query("SELECT pgtrickle.refresh_stream_table('upgrade_epoch_stream')")
        .execute(&mut *conn)
        .await
        .expect("refresh differentially after protected upgrade recovery");
    let (action, strategy, operations): (String, String, i64) = sqlx::query_as(
        "SELECT h.action, h.merge_strategy_used, s.ann_churn_operations FROM pgtrickle.pgt_refresh_history h \
         JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
         WHERE s.pgt_name='upgrade_epoch_stream' AND h.status='COMPLETED' \
         ORDER BY h.refresh_id DESC LIMIT 1",
    )
    .fetch_one(&mut *conn)
    .await
    .expect("read post-upgrade differential result");
    assert_eq!(action, "DIFFERENTIAL");
    assert_eq!(strategy, "APPEND_ONLY");
    assert!(
        operations > 0,
        "expected differential churn after protected recovery"
    );
    let exact: bool = sqlx::query_scalar(
        "SELECT (SELECT array_agg(id ORDER BY id) FROM upgrade_epoch_source) \
         IS NOT DISTINCT FROM (SELECT array_agg(id ORDER BY id) FROM upgrade_epoch_stream)",
    )
    .fetch_one(&mut *conn)
    .await
    .expect("compare post-upgrade source and stream table as multisets");
    assert!(exact, "differential catch-up did not match source rows");
    sqlx::query("INSERT INTO upgrade_epoch_immediate_source VALUES (2)")
        .execute(&mut *conn)
        .await
        .expect("insert after upgrade");
    let immediate_churn: (i64, i64) = sqlx::query_as("SELECT ann_churn_generation, ann_churn_operations FROM pgtrickle.pgt_stream_tables WHERE pgt_name='upgrade_epoch_immediate'")
        .fetch_one(&mut *conn).await.expect("read immediate churn after upgrade");
    assert!(immediate_churn.1 > 0);
    let before: i64 = sqlx::query_scalar("SELECT ann_refresh_epoch FROM pgtrickle.pgt_stream_tables WHERE pgt_name='upgrade_epoch_immediate'")
        .fetch_one(&mut *conn).await.expect("read immediate epoch");
    sqlx::query("TRUNCATE upgrade_epoch_immediate_source")
        .execute(&mut *conn)
        .await
        .expect("truncate after upgrade");
    let after: i64 = sqlx::query_scalar("SELECT ann_refresh_epoch FROM pgtrickle.pgt_stream_tables WHERE pgt_name='upgrade_epoch_immediate'")
        .fetch_one(&mut *conn).await.expect("read epoch after truncate");
    assert!(after > before);
    let after_truncate: (i64, i64) = sqlx::query_as("SELECT ann_churn_generation, ann_churn_operations FROM pgtrickle.pgt_stream_tables WHERE pgt_name='upgrade_epoch_immediate'")
        .fetch_one(&mut *conn).await.expect("read churn after truncate");
    assert!(after_truncate.0 > immediate_churn.0);
}

/// A tracked source for an IMMEDIATE stream table has no CDC buffer, while a
/// DIFFERENTIAL source with a buffer must still have its CDC trigger rebuilt.
#[tokio::test]
#[ignore]
async fn test_upgrade_rebuild_cdc_triggers_immediate_without_buffer_succeeds() {
    let from_version = std::env::var("PGS_UPGRADE_FROM").unwrap_or_default();
    let to_version = std::env::var("PGS_UPGRADE_TO").unwrap_or_default();
    if !matches!(from_version.as_str(), "0.97.0" | "0.107.0") || to_version != "0.108.2" {
        eprintln!("SKIP: requires 0.97.0 -> 0.108.2 or 0.107.0 -> 0.108.2");
        return;
    }

    let db = E2eDb::new_without_extension().await;
    db.execute(&format!(
        "CREATE EXTENSION pg_trickle VERSION '{from_version}' CASCADE"
    ))
    .await;

    // Seed the old catalog directly: this image loads the current library with
    // the old SQL catalog, so invoking an old API before ALTER EXTENSION UPDATE
    // would run current code against an incompatible catalog.
    db.execute("CREATE TABLE upgrade_imm_source (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute("CREATE TABLE upgrade_imm_st (__pgt_row_id BYTEA PRIMARY KEY, id INT, val TEXT)")
        .await;
    db.execute(
        "INSERT INTO pgtrickle.pgt_stream_tables \
         (pgt_relid, pgt_name, pgt_schema, defining_query, original_query, \
          refresh_mode, requested_refresh_mode, status, is_populated, defining_search_path) \
         VALUES ('public.upgrade_imm_st'::regclass, 'upgrade_imm_st', 'public', \
                 'SELECT id, val FROM upgrade_imm_source', \
                 'SELECT id, val FROM upgrade_imm_source', \
                 'IMMEDIATE', 'IMMEDIATE', 'ACTIVE', true, 'public, pg_catalog')",
    )
    .await;
    db.execute(
        "INSERT INTO pgtrickle.pgt_dependencies (pgt_id, source_relid, source_type, columns_used) \
         SELECT pgt_id, 'public.upgrade_imm_source'::regclass, 'TABLE', ARRAY['id', 'val'] \
         FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'upgrade_imm_st'",
    )
    .await;
    let immediate_source_oid = db.table_oid("upgrade_imm_source").await;
    let immediate_buffer_exists: bool = db
        .query_scalar(&format!(
            "SELECT to_regclass('pgtrickle_changes.changes_{immediate_source_oid}') IS NOT NULL"
        ))
        .await;
    assert!(
        !immediate_buffer_exists,
        "IMMEDIATE source must have no CDC buffer"
    );

    db.execute("CREATE TABLE upgrade_cdc_source (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute("CREATE TABLE upgrade_cdc_st (__pgt_row_id BYTEA PRIMARY KEY, id INT, val TEXT)")
        .await;
    db.execute(
        "INSERT INTO pgtrickle.pgt_stream_tables \
         (pgt_relid, pgt_name, pgt_schema, defining_query, original_query, \
          refresh_mode, requested_refresh_mode, status, is_populated, defining_search_path) \
         VALUES ('public.upgrade_cdc_st'::regclass, 'upgrade_cdc_st', 'public', \
                 'SELECT id, val FROM upgrade_cdc_source', \
                 'SELECT id, val FROM upgrade_cdc_source', \
                 'DIFFERENTIAL', 'DIFFERENTIAL', 'ACTIVE', true, 'public, pg_catalog')",
    )
    .await;
    db.execute(
        "INSERT INTO pgtrickle.pgt_dependencies (pgt_id, source_relid, source_type, columns_used) \
         SELECT pgt_id, 'public.upgrade_cdc_source'::regclass, 'TABLE', ARRAY['id', 'val'] \
         FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'upgrade_cdc_st'",
    )
    .await;
    let cdc_source_oid = db.table_oid("upgrade_cdc_source").await;
    db.execute(&format!(
        "CREATE TABLE pgtrickle_changes.changes_{cdc_source_oid} ( \
             change_id BIGSERIAL, lsn PG_LSN NOT NULL, action CHAR(1) NOT NULL, \
             source_xid XID DEFAULT pg_current_xact_id()::xid, source_commit_at TIMESTAMPTZ, \
             __pgt_row_id BYTEA NOT NULL, changed_cols VARBIT, id INT, val TEXT, \
             __pgt_trace_context TEXT)"
    ))
    .await;

    let result: String = db
        .query_scalar("SELECT pgtrickle.rebuild_cdc_triggers()")
        .await;
    assert_eq!(result, "done");
    let trigger_exists: bool = db
        .query_scalar(&format!(
            "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_trigger \
             WHERE tgrelid = {cdc_source_oid}::oid AND NOT tgisinternal \
               AND tgname LIKE 'pg_trickle_cdc_%')"
        ))
        .await;
    assert!(trigger_exists, "CDC-backed source trigger must be rebuilt");

    db.execute(&format!(
        "ALTER EXTENSION pg_trickle UPDATE TO '{to_version}'"
    ))
    .await;
    let upgraded_version: String = db
        .query_scalar("SELECT extversion FROM pg_extension WHERE extname = 'pg_trickle'")
        .await;
    assert_eq!(upgraded_version, to_version);

    db.execute("INSERT INTO upgrade_cdc_source VALUES (42, 'captured')")
        .await;
    let captured_rows: i64 = db
        .query_scalar(&format!(
            "SELECT count(*) FROM pgtrickle_changes.changes_{cdc_source_oid} \
             WHERE action = 'I' AND id = 42 AND val = 'captured'"
        ))
        .await;
    assert_eq!(captured_rows, 1, "rebuilt CDC trigger must capture DML");
}

#[tokio::test]
#[ignore]
async fn test_upgrade_v0877_backfills_defining_search_path() {
    if !upgrade_image_available()
        || std::env::var("PGS_UPGRADE_FROM").as_deref() != Ok("0.87.6")
        || std::env::var("PGS_UPGRADE_TO").as_deref() != Ok(CURRENT_PG_TRICKLE_VERSION)
    {
        eprintln!("SKIP: requires the 0.87.6 -> 0.87.7 upgrade image");
        return;
    }

    let db = E2eDb::new_without_extension().await;
    db.execute("CREATE EXTENSION pg_trickle VERSION '0.87.6' CASCADE")
        .await;
    db.execute("CREATE ROLE lsec_upgrade_owner").await;
    db.execute("CREATE TABLE public.lsec_upgrade_storage (id integer)")
        .await;
    db.execute("ALTER TABLE public.lsec_upgrade_storage OWNER TO lsec_upgrade_owner")
        .await;
    db.execute(
        "INSERT INTO pgtrickle.pgt_stream_tables \
         (pgt_relid, pgt_name, pgt_schema, defining_query) \
         VALUES ('public.lsec_upgrade_storage'::regclass, \
                 'lsec_upgrade_storage', 'public', 'SELECT id FROM public.lsec_upgrade_storage')",
    )
    .await;

    db.execute("ALTER EXTENSION pg_trickle UPDATE TO '0.87.7'")
        .await;

    let path: String = db
        .query_scalar(
            "SELECT defining_search_path \
             FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_name = 'lsec_upgrade_storage'",
        )
        .await;
    assert_eq!(path, "\"lsec_upgrade_owner\", public");

    let not_null: bool = db
        .query_scalar(
            "SELECT is_nullable = 'NO' \
         FROM information_schema.columns \
         WHERE table_schema = 'pgtrickle' \
           AND table_name = 'pgt_stream_tables' \
           AND column_name = 'defining_search_path'",
        )
        .await;
    assert!(not_null);
}

#[tokio::test]
#[ignore]
async fn test_upgrade_v0877_missing_storage_aborts_before_catalog_mutation() {
    if !upgrade_image_available()
        || std::env::var("PGS_UPGRADE_FROM").as_deref() != Ok("0.87.6")
        || std::env::var("PGS_UPGRADE_TO").as_deref() != Ok(CURRENT_PG_TRICKLE_VERSION)
    {
        eprintln!("SKIP: requires the 0.87.6 -> 0.87.7 upgrade image");
        return;
    }

    let db = E2eDb::new_without_extension().await;
    db.execute("CREATE EXTENSION pg_trickle VERSION '0.87.6' CASCADE")
        .await;
    db.execute(
        "INSERT INTO pgtrickle.pgt_stream_tables \
         (pgt_relid, pgt_name, pgt_schema, defining_query) \
         VALUES (4000000000::oid, 'lsec_missing_storage', 'public', 'SELECT 1')",
    )
    .await;

    let result = db
        .try_execute("ALTER EXTENSION pg_trickle UPDATE TO '0.87.7'")
        .await;
    assert!(
        result.is_err(),
        "upgrade must reject a missing storage relation"
    );

    let ext_version: String = db
        .query_scalar("SELECT extversion FROM pg_extension WHERE extname = 'pg_trickle'")
        .await;
    assert_eq!(ext_version, "0.87.6");
    let column_exists: bool = db
        .query_scalar(
            "SELECT EXISTS ( \
         SELECT 1 FROM information_schema.columns \
         WHERE table_schema = 'pgtrickle' \
           AND table_name = 'pgt_stream_tables' \
           AND column_name = 'defining_search_path')",
        )
        .await;
    assert!(
        !column_exists,
        "failed upgrade must leave the old catalog unchanged"
    );
}

// ══════════════════════════════════════════════════════════════════════
// L8 — All new functions exist after ALTER EXTENSION UPDATE
// ══════════════════════════════════════════════════════════════════════

#[tokio::test]
#[ignore]
async fn test_upgrade_v088_window_catalog_rows_remain_valid() {
    if std::env::var("PGS_UPGRADE_FROM").as_deref() != Ok("0.88.0")
        || std::env::var("PGS_UPGRADE_TO").as_deref() != Ok(CURRENT_PG_TRICKLE_VERSION)
    {
        return;
    }

    let db = E2eDb::new_without_extension().await;
    db.execute("CREATE EXTENSION pg_trickle VERSION '0.88.0' CASCADE")
        .await;
    db.execute("CREATE TABLE upgrade_window_source (id bigint PRIMARY KEY, value int NOT NULL)")
        .await;
    db.execute("INSERT INTO upgrade_window_source VALUES (1, 20), (2, 10)")
        .await;
    // Seed a v0.88 catalog row directly. The test image contains the v0.89
    // library, which cannot safely execute v0.88 SQL functions before upgrade.
    db.execute(
        "CREATE TABLE upgrade_window_st ( \
             __pgt_row_id bytea NOT NULL, id bigint, value integer, rn bigint)",
    )
    .await;
    db.execute(
        "INSERT INTO upgrade_window_st \
         SELECT decode(md5(id::text), 'hex'), id, value, \
                ROW_NUMBER() OVER (ORDER BY value, id) \
         FROM public.upgrade_window_source",
    )
    .await;
    db.execute(
        "INSERT INTO pgtrickle.pgt_stream_tables ( \
             pgt_relid, pgt_name, pgt_schema, defining_query, original_query, \
             schedule, refresh_mode, requested_refresh_mode, status, is_populated, \
             defining_search_path) \
         VALUES ( \
             'public.upgrade_window_st'::regclass, 'upgrade_window_st', 'public', \
             'SELECT id, value, ROW_NUMBER() OVER (ORDER BY value, id) AS rn FROM public.upgrade_window_source', \
             'SELECT id, value, ROW_NUMBER() OVER (ORDER BY value, id) AS rn FROM public.upgrade_window_source', \
             NULL, 'DIFFERENTIAL', 'DIFFERENTIAL', 'SUSPENDED', true, 'public, pg_catalog')",
    )
    .await;
    let pgt_id: i64 = db
        .query_scalar(
            "SELECT pgt_id FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_name = 'upgrade_window_st'",
        )
        .await;
    db.execute(&format!(
        "INSERT INTO pgtrickle.pgt_dependencies \
         (pgt_id, source_relid, source_type, source_stable_name) \
         VALUES ({pgt_id}, 'public.upgrade_window_source'::regclass, \
                 'TABLE', 'public.upgrade_window_source')"
    ))
    .await;

    db.execute(UPDATE_TO_CURRENT).await;

    let (strategy_is_null, registry_exists, release_recorded): (bool, bool, bool) = sqlx::query_as(
        "SELECT st.window_strategy IS NULL, \
                    to_regclass('pgtrickle.pgt_window_states') IS NOT NULL, \
                    EXISTS (SELECT 1 FROM pgtrickle.pgt_schema_version WHERE version = '0.89.0') \
             FROM pgtrickle.pgt_stream_tables st WHERE st.pgt_id = $1",
    )
    .bind(pgt_id)
    .fetch_one(&db.pool)
    .await
    .expect("load upgraded v0.88 window row");
    assert!(
        strategy_is_null,
        "migration must not invent unvalidated state"
    );
    assert!(registry_exists);
    assert!(release_recorded);

    let dump_filter: String = db
        .query_scalar(
            "SELECT cfg.condition \
             FROM pg_catalog.pg_extension e, \
                  LATERAL unnest(e.extconfig, e.extcondition) cfg(relid, condition) \
             WHERE e.extname = 'pg_trickle' \
               AND cfg.relid = 'pgtrickle.pgt_window_states'::regclass",
        )
        .await;
    assert_eq!(dump_filter, "WHERE false");

    // The first v0.89 inspection plans the legacy row without inventing state
    // for the benchmark-rejected candidate.
    let _: serde_json::Value = db
        .query_scalar("SELECT pgtrickle.explain_json('public.upgrade_window_st')")
        .await;
    let (strategy_persisted, runtime_enabled, registry_rows, needs_reinit): (
        bool,
        bool,
        i64,
        bool,
    ) = sqlx::query_as(
        "SELECT st.window_strategy IS NOT NULL, \
                COALESCE(( \
                    SELECT bool_or((function ->> 'runtime_enabled')::boolean) \
                    FROM jsonb_array_elements(st.window_strategy -> 'nodes') node, \
                         jsonb_array_elements(node -> 'functions') function \
                ), false), \
                (SELECT count(*) FROM pgtrickle.pgt_window_states ws WHERE ws.pgt_id = st.pgt_id), \
                st.needs_reinit \
         FROM pgtrickle.pgt_stream_tables st WHERE st.pgt_id = $1",
    )
    .bind(pgt_id)
    .fetch_one(&db.pool)
    .await
    .expect("inspect lazily planned upgraded window row");
    assert!(strategy_persisted);
    assert!(!runtime_enabled);
    assert_eq!(registry_rows, 0);
    assert!(!needs_reinit);
    db.assert_st_matches_query(
        "public.upgrade_window_st",
        "SELECT id, value, ROW_NUMBER() OVER (ORDER BY value, id) AS rn \
         FROM public.upgrade_window_source",
    )
    .await;

    // Rebuild the v0.88 CDC/frontier metadata before consuming a new interval,
    // then prove explicit DIFFERENTIAL remains exact after migration.
    db.execute("SELECT pgtrickle.repair_stream_table('public.upgrade_window_st')")
        .await;
    db.refresh_st("public.upgrade_window_st").await;
    db.execute_seq(&[
        "INSERT INTO upgrade_window_source VALUES (3, 15)",
        "UPDATE upgrade_window_source SET value = 5 WHERE id = 1",
        "DELETE FROM upgrade_window_source WHERE id = 2",
    ])
    .await;
    db.refresh_st("public.upgrade_window_st").await;
    db.assert_st_matches_query(
        "public.upgrade_window_st",
        "SELECT id, value, ROW_NUMBER() OVER (ORDER BY value, id) AS rn \
         FROM public.upgrade_window_source",
    )
    .await;
}

/// Install from old version, run ALTER EXTENSION UPDATE, verify all
/// new functions are callable.
#[tokio::test]
#[ignore]
async fn test_upgrade_chain_new_functions_exist() {
    if !upgrade_image_available() {
        eprintln!("SKIP: PGS_UPGRADE_FROM not set (need upgrade E2E image)");
        return;
    }
    let from_version = std::env::var("PGS_UPGRADE_FROM").unwrap();
    let to_version =
        std::env::var("PGS_UPGRADE_TO").unwrap_or_else(|_| CURRENT_PG_TRICKLE_VERSION.into());

    // The .so binary is always the current version. Calling pg_trickle functions
    // requires the SQL catalog to match — skip when upgrading to an older version.
    let lib_version = env!("CARGO_PKG_VERSION");
    if to_version != lib_version {
        eprintln!(
            "SKIP: test_upgrade_chain_new_functions_exist requires SQL version to match \
             binary version ({lib_version}), got PGS_UPGRADE_TO={to_version}"
        );
        return;
    }

    // Start container WITHOUT auto-extension, install old version manually
    let db = E2eDb::new_without_extension().await;

    // Install old version
    db.execute(&format!(
        "CREATE EXTENSION pg_trickle VERSION '{from_version}' CASCADE"
    ))
    .await;

    // Verify old version is installed
    let installed_version: String = db
        .query_scalar("SELECT extversion FROM pg_extension WHERE extname = 'pg_trickle'")
        .await;
    assert_eq!(installed_version, from_version);

    // Run the upgrade
    db.execute(&format!(
        "ALTER EXTENSION pg_trickle UPDATE TO '{to_version}'"
    ))
    .await;

    // Verify new version
    let new_version: String = db
        .query_scalar("SELECT extversion FROM pg_extension WHERE extname = 'pg_trickle'")
        .await;
    assert_eq!(new_version, to_version);

    // All new functions in 0.2.0 must be callable
    let new_functions = vec![
        "SELECT * FROM pgtrickle.change_buffer_sizes()",
        "SELECT * FROM pgtrickle.health_check()",
        "SELECT * FROM pgtrickle.dependency_tree()",
        "SELECT * FROM pgtrickle.trigger_inventory()",
        "SELECT * FROM pgtrickle.refresh_timeline(50)",
        "SELECT pgtrickle.version()",
        "SELECT * FROM pgtrickle.diamond_groups()",
        "SELECT * FROM pgtrickle.pgt_scc_status()",
    ];

    for func_call in &new_functions {
        let result = sqlx::query(*func_call).fetch_all(&db.pool).await;
        assert!(
            result.is_ok(),
            "Function call failed after upgrade: {func_call}: {:?}",
            result.err()
        );
    }
}

/// Existing v0.108.0 installations receive the updated health view through the
/// real extension migration, with their IMMEDIATE streams and grants retained.
#[tokio::test]
#[ignore]
async fn test_upgrade_quick_health_reports_broken_immediate_cascades() {
    if !upgrade_image_available() {
        eprintln!("SKIP: PGS_UPGRADE_FROM not set (need upgrade E2E image)");
        return;
    }
    let from_version = std::env::var("PGS_UPGRADE_FROM").unwrap();
    let to_version =
        std::env::var("PGS_UPGRADE_TO").unwrap_or_else(|_| CURRENT_PG_TRICKLE_VERSION.into());
    if from_version != "0.108.0" || to_version != CURRENT_PG_TRICKLE_VERSION {
        eprintln!("SKIP: requires the 0.108.0 -> {CURRENT_PG_TRICKLE_VERSION} upgrade image");
        return;
    }

    let db = E2eDb::new_without_extension().await;
    db.execute(&format!(
        "CREATE EXTENSION pg_trickle VERSION '{from_version}' CASCADE"
    ))
    .await;
    db.execute("CREATE ROLE quick_health_reader").await;
    db.execute("GRANT USAGE ON SCHEMA pgtrickle TO quick_health_reader")
        .await;
    db.execute("GRANT SELECT ON pgtrickle.quick_health TO quick_health_reader")
        .await;
    db.execute("CREATE TABLE upgrade_qh_src (id INT PRIMARY KEY, val INT)")
        .await;
    db.execute("INSERT INTO upgrade_qh_src VALUES (1, 10)")
        .await;
    // Seed the old catalog without calling the current binary's V3-only API.
    db.execute_seq(&[
        "CREATE TABLE upgrade_qh_imm (__pgt_row_id BYTEA PRIMARY KEY, id INT, val INT)",
        "INSERT INTO upgrade_qh_imm \
         SELECT pgtrickle.encode_row_id_v2('SCAN_KEY', ROW(id)), id, val FROM upgrade_qh_src",
        "INSERT INTO pgtrickle.pgt_stream_tables \
         (pgt_relid, pgt_name, pgt_schema, defining_query, original_query, \
          refresh_mode, requested_refresh_mode, status, is_populated, defining_search_path, \
          row_identity_version, row_probe_version) \
         VALUES ('public.upgrade_qh_imm'::regclass, 'upgrade_qh_imm', 'public', \
                 'SELECT id, val FROM upgrade_qh_src', 'SELECT id, val FROM upgrade_qh_src', \
                 'IMMEDIATE', 'IMMEDIATE', 'ACTIVE', true, 'public, pg_catalog', 2, 1)",
        "INSERT INTO pgtrickle.pgt_dependencies (pgt_id, source_relid, source_type, columns_used) \
         SELECT pgt_id, 'public.upgrade_qh_src'::regclass, 'TABLE', ARRAY['id', 'val'] \
         FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'upgrade_qh_imm'",
    ])
    .await;

    db.execute(&format!(
        "ALTER EXTENSION pg_trickle UPDATE TO '{to_version}'"
    ))
    .await;
    let installed_version: String = db
        .query_scalar("SELECT extversion FROM pg_extension WHERE extname = 'pg_trickle'")
        .await;
    assert_eq!(installed_version, to_version);

    let columns: String = db
        .query_scalar(
            "SELECT string_agg(column_name || ':' || data_type, ',' ORDER BY ordinal_position) \
             FROM information_schema.columns \
             WHERE table_schema = 'pgtrickle' AND table_name = 'quick_health'",
        )
        .await;
    assert_eq!(
        columns,
        "total_stream_tables:bigint,error_tables:bigint,stale_tables:bigint,\
         scheduler_running:boolean,status:text,broken_immediate_tables:bigint"
    );
    let privilege_retained: bool = db
        .query_scalar(
            "SELECT has_table_privilege('quick_health_reader', \
             'pgtrickle.quick_health', 'SELECT')",
        )
        .await;
    assert!(
        privilege_retained,
        "CREATE OR REPLACE VIEW must retain grants"
    );
    let missing_before_repair: i64 = db
        .query_scalar("SELECT broken_immediate_tables FROM pgtrickle.quick_health")
        .await;
    assert_eq!(missing_before_repair, 1);
    db.execute("SELECT pgtrickle.repair_stream_table('upgrade_qh_imm')")
        .await;
    db.assert_st_matches_query("upgrade_qh_imm", "SELECT id, val FROM upgrade_qh_src")
        .await;
    let healthy_count: i64 = db
        .query_scalar("SELECT broken_immediate_tables FROM pgtrickle.quick_health")
        .await;
    assert_eq!(healthy_count, 0);

    let pgt_id: i64 = db
        .query_scalar(
            "SELECT pgt_id FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_name = 'upgrade_qh_imm'",
        )
        .await;
    db.execute(&format!(
        "ALTER TABLE upgrade_qh_src DISABLE TRIGGER pgt_ivm_after_upd_{pgt_id}"
    ))
    .await;
    let broken_count: i64 = db
        .query_scalar("SELECT broken_immediate_tables FROM pgtrickle.quick_health")
        .await;
    let broken_status: String = db
        .query_scalar("SELECT status FROM pgtrickle.quick_health")
        .await;
    assert_eq!(broken_count, 1);
    assert_eq!(broken_status, "CRITICAL");
    db.execute("SELECT pgtrickle.repair_stream_table('upgrade_qh_imm')")
        .await;
    let repaired_count: i64 = db
        .query_scalar("SELECT broken_immediate_tables FROM pgtrickle.quick_health")
        .await;
    assert_eq!(repaired_count, 0);

    db.execute(&format!(
        "DROP TRIGGER pgt_ivm_after_ins_{pgt_id} ON upgrade_qh_src"
    ))
    .await;
    let missing_count: i64 = db
        .query_scalar("SELECT broken_immediate_tables FROM pgtrickle.quick_health")
        .await;
    let missing_status: String = db
        .query_scalar("SELECT status FROM pgtrickle.quick_health")
        .await;
    assert_eq!(missing_count, 1);
    assert_eq!(missing_status, "CRITICAL");
    db.execute("SELECT pgtrickle.repair_stream_table('upgrade_qh_imm')")
        .await;
    db.assert_st_matches_query("upgrade_qh_imm", "SELECT id, val FROM upgrade_qh_src")
        .await;
    let healthy_again: i64 = db
        .query_scalar("SELECT broken_immediate_tables FROM pgtrickle.quick_health")
        .await;
    assert_eq!(healthy_again, 0);

    let fresh = E2eDb::new().await.with_extension().await;
    let upgraded_definition: String = db
        .query_scalar("SELECT pg_get_viewdef('pgtrickle.quick_health'::regclass, true)")
        .await;
    let fresh_definition: String = fresh
        .query_scalar("SELECT pg_get_viewdef('pgtrickle.quick_health'::regclass, true)")
        .await;
    assert_eq!(upgraded_definition, fresh_definition);
    let fresh_columns: String = fresh
        .query_scalar(
            "SELECT string_agg(column_name || ':' || data_type, ',' ORDER BY ordinal_position) \
             FROM information_schema.columns \
             WHERE table_schema = 'pgtrickle' AND table_name = 'quick_health'",
        )
        .await;
    assert_eq!(columns, fresh_columns);
}

// ══════════════════════════════════════════════════════════════════════
// L9 — Existing stream tables survive upgrade and refresh
// ══════════════════════════════════════════════════════════════════════

/// Install old version, populate source data, upgrade, then verify that
/// stream tables can be created and refreshed on the upgraded schema.
///
/// Note: we cannot call `create_stream_table()` *before* the upgrade because
/// the Docker image contains only the current binary (0.2.2). That binary's
/// `create_stream_table` inserts columns (`topk_offset`, `has_keyless_source`,
/// `function_hashes`) that do not exist in the 0.1.3 schema. Testing that
/// stream tables created under a true 0.1.3 binary survive the upgrade is
/// covered by the archive-snapshot tests (L1–L7) and manual upgrade validation.
/// This test validates: source data survives the upgrade, the full upgrade
/// chain completes, and the upgraded schema is fully usable.
#[tokio::test]
#[ignore]
async fn test_upgrade_chain_stream_tables_survive() {
    if !upgrade_image_available() {
        return;
    }
    let from_version = std::env::var("PGS_UPGRADE_FROM").unwrap();
    let to_version =
        std::env::var("PGS_UPGRADE_TO").unwrap_or_else(|_| CURRENT_PG_TRICKLE_VERSION.into());

    // The .so binary is always the current version. Calling pg_trickle functions
    // requires the SQL catalog to match — skip when upgrading to an older version.
    let lib_version = env!("CARGO_PKG_VERSION");
    if to_version != lib_version {
        eprintln!(
            "SKIP: test_upgrade_chain_stream_tables_survive requires SQL version to match \
             binary version ({lib_version}), got PGS_UPGRADE_TO={to_version}"
        );
        return;
    }

    let db = E2eDb::new_without_extension().await;
    db.execute(&format!(
        "CREATE EXTENSION pg_trickle VERSION '{from_version}' CASCADE"
    ))
    .await;

    // Create source table and populate under old version.
    // We intentionally do NOT call create_stream_table() here — the 0.2.2
    // binary cannot write to the 0.1.3 catalog schema (missing columns).
    db.execute("CREATE TABLE upgrade_src (id INT PRIMARY KEY, name TEXT)")
        .await;
    db.execute("INSERT INTO upgrade_src VALUES (1, 'alice'), (2, 'bob')")
        .await;

    // Upgrade (applies 0.1.3→0.2.0, 0.2.0→0.2.1, and 0.2.1→0.2.2 migration scripts)
    db.execute(&format!(
        "ALTER EXTENSION pg_trickle UPDATE TO '{to_version}'"
    ))
    .await;

    // Verify the upgrade reached the expected version
    let new_version: String = db
        .query_scalar("SELECT extversion FROM pg_extension WHERE extname = 'pg_trickle'")
        .await;
    assert_eq!(new_version, to_version);

    // Source data must survive the upgrade
    let src_count: i64 = db.query_scalar("SELECT count(*) FROM upgrade_src").await;
    assert_eq!(src_count, 2);

    // Create a stream table with the upgraded schema — must work
    db.create_st(
        "upgrade_st",
        "SELECT id, name FROM upgrade_src",
        "1m",
        "FULL",
    )
    .await;
    assert_eq!(db.count("public.upgrade_st").await, 2);

    // Insert more data and refresh — must work on upgraded schema
    db.execute("INSERT INTO upgrade_src VALUES (3, 'carol')")
        .await;
    db.refresh_st("upgrade_st").await;
    assert_eq!(db.count("public.upgrade_st").await, 3);

    // Verify data correctness: ST must exactly match source after upgrade + refresh
    db.assert_st_matches_query("public.upgrade_st", "SELECT id, name FROM upgrade_src")
        .await;
}

#[tokio::test]
#[ignore]
async fn test_upgrade_partition_retention_on_existing_stream() {
    let from = std::env::var("PGS_UPGRADE_FROM").unwrap_or_default();
    let to = std::env::var("PGS_UPGRADE_TO").unwrap_or_default();
    if !matches!(
        (from.as_str(), to.as_str()),
        ("0.110.0", "0.111.0") | ("0.110.1", "0.110.2")
    ) {
        eprintln!("SKIP: no partition retention fixture for {from} to {to}");
        return;
    }
    let db = E2eDb::new_without_extension().await;
    db.execute(&format!(
        "CREATE EXTENSION pg_trickle VERSION '{from}' CASCADE"
    ))
    .await;
    e2e::disable_scheduler(&db).await;
    db.execute("CREATE TABLE upgrade_retention_src (id INT NOT NULL, d DATE NOT NULL, amount INT NOT NULL, PRIMARY KEY (id,d)) PARTITION BY RANGE (d)").await;
    db.execute("CREATE TABLE upgrade_retention_old PARTITION OF upgrade_retention_src FOR VALUES FROM ('2025-01-01') TO ('2026-01-01')").await;
    db.execute("CREATE TABLE upgrade_retention_live PARTITION OF upgrade_retention_src FOR VALUES FROM ('2026-01-01') TO ('2027-01-01')").await;
    db.execute("INSERT INTO upgrade_retention_src VALUES (1,'2025-06-01',10), (2,'2026-06-01',20)")
        .await;
    let query =
        "SELECT d, SUM(amount) AS total, COUNT(*) AS n FROM upgrade_retention_src GROUP BY d";
    db.create_st("upgrade_retention_st", query, "1h", "DIFFERENTIAL")
        .await;
    db.execute("CREATE TABLE upgrade_sealed_src (id INT NOT NULL, d DATE NOT NULL, amount INT NOT NULL, PRIMARY KEY (id,d)) PARTITION BY RANGE (d)").await;
    db.execute("CREATE TABLE upgrade_sealed_old PARTITION OF upgrade_sealed_src FOR VALUES FROM ('2025-01-01') TO ('2026-01-01')").await;
    db.execute("CREATE TABLE upgrade_sealed_live PARTITION OF upgrade_sealed_src FOR VALUES FROM ('2026-01-01') TO ('2027-01-01')").await;
    db.execute("INSERT INTO upgrade_sealed_src VALUES (1,'2025-06-01',7), (2,'2026-06-01',11)")
        .await;
    db.create_st(
        "upgrade_sealed_st",
        "SELECT d, SUM(amount) AS total, COUNT(*) AS n FROM upgrade_sealed_src GROUP BY d",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    let baseline: Vec<(String, i64, i64)> = sqlx::query_as(
        "SELECT d::text, SUM(amount), COUNT(*) FROM upgrade_sealed_src GROUP BY d ORDER BY d",
    )
    .fetch_all(&db.pool)
    .await
    .expect("capture retained baseline before upgrade");
    if from == "0.110.0" {
        // The published predecessor has retention APIs and automatic capture.
        db.execute(
            "SELECT pgtrickle.set_stream_table_partition_retention('upgrade_retention_st','OFF')",
        )
        .await;
        db.execute("SELECT pgtrickle.set_stream_table_partition_retention('upgrade_sealed_st','RETAIN','d','2026-01-01')").await;
        db.execute("ALTER TABLE upgrade_sealed_src DETACH PARTITION upgrade_sealed_old")
            .await;
    } else {
        install_legacy_sealed_fixture(&db).await;
    }
    db.execute(&format!("ALTER EXTENSION pg_trickle UPDATE TO '{to}'"))
        .await;
    let installed: (String, bool) = sqlx::query_as("SELECT extversion, EXISTS (SELECT 1 FROM pg_catalog.pg_event_trigger WHERE evtname = 'pg_trickle_ddl_start_tracker' AND evtevent = 'ddl_command_start') FROM pg_catalog.pg_extension WHERE extname = 'pg_trickle'")
        .fetch_one(&db.pool).await.expect("inspect upgraded extension");
    assert_eq!(installed, (to, true));
    let status: serde_json::Value = db
        .query_scalar(
            "SELECT pgtrickle.get_stream_table_partition_retention('upgrade_retention_st')",
        )
        .await;
    assert_eq!(status, serde_json::json!({"enabled": false}));
    db.execute("SELECT pgtrickle.set_stream_table_partition_retention('upgrade_retention_st', 'TRIM', 'd', '2026-01-01')").await;
    db.execute("INSERT INTO upgrade_retention_src VALUES (3,'2025-06-01',3)")
        .await;
    db.execute("ALTER TABLE upgrade_retention_src DETACH PARTITION upgrade_retention_old")
        .await;
    db.assert_st_matches_query("upgrade_retention_st", query)
        .await;
    let rows: Vec<(String, i64, i64)> =
        sqlx::query_as("SELECT d::text, total, n FROM upgrade_retention_st ORDER BY d")
            .fetch_all(&db.pool)
            .await
            .expect("read upgraded stream output");
    assert_eq!(rows, vec![("2026-06-01".into(), 20, 1)]);
    let action: (String, String, bool) = sqlx::query_as("SELECT h.action, h.status, h.was_full_fallback FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) WHERE s.pgt_name = 'upgrade_retention_st' ORDER BY h.refresh_id DESC LIMIT 1")
        .fetch_one(&db.pool).await.expect("read upgraded refresh action");
    assert_eq!(action, ("DIFFERENTIAL".into(), "COMPLETED".into(), false));
    let status: serde_json::Value = db
        .query_scalar("SELECT pgtrickle.get_stream_table_partition_retention('upgrade_sealed_st')")
        .await;
    assert_eq!(
        status["sealed_ranges"],
        serde_json::json!([{"lower":"2025-01-01", "upper":"2026-01-01"}])
    );
    let retained: Vec<(String, i64, i64)> =
        sqlx::query_as("SELECT d::text, total, n FROM upgrade_sealed_st ORDER BY d")
            .fetch_all(&db.pool)
            .await
            .expect("read retained output after upgrade");
    assert_eq!(retained, baseline);
    db.execute("INSERT INTO upgrade_sealed_src VALUES (3,'2026-06-01',4)")
        .await;
    let mut expected = baseline;
    expected[1].1 += 4;
    expected[1].2 += 1;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        db.refresh_st_with_retry("upgrade_sealed_st").await;
        let rows: Vec<(String, i64, i64)> =
            sqlx::query_as("SELECT d::text, total, n FROM upgrade_sealed_st ORDER BY d")
                .fetch_all(&db.pool)
                .await
                .expect("read post-upgrade differential output");
        if rows == expected {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "upgraded retained output did not converge: {rows:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let action: (String, String, bool) = sqlx::query_as("SELECT h.action, h.status, h.was_full_fallback FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) WHERE s.pgt_name = 'upgrade_sealed_st' ORDER BY h.refresh_id DESC LIMIT 1")
        .fetch_one(&db.pool).await.expect("read retained post-upgrade refresh action");
    assert_eq!(action, ("DIFFERENTIAL".into(), "COMPLETED".into(), false));
    db.execute("UPDATE pgtrickle.pgt_stream_tables SET refresh_mode = 'FULL' WHERE pgt_id = (SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'upgrade_sealed_st')").await;
    let error = db
        .try_execute("SELECT pgtrickle.refresh_stream_table('upgrade_sealed_st')")
        .await
        .expect_err("FULL must not erase retained data after upgrade");
    assert!(
        error.to_string().contains("retained partition history"),
        "{error}"
    );
    let retained: Vec<(String, i64, i64)> =
        sqlx::query_as("SELECT d::text, total, n FROM upgrade_sealed_st ORDER BY d")
            .fetch_all(&db.pool)
            .await
            .expect("read retained output after rejected FULL");
    assert_eq!(retained, expected);
}

async fn install_legacy_sealed_fixture(db: &E2eDb) {
    // Model a prior retained installation with the capture guarantees it needs.
    db.execute("CREATE FUNCTION pgtrickle.retention_upgrade_fixture(text,text,text,text) RETURNS void LANGUAGE c SECURITY DEFINER SET search_path TO pgtrickle, pg_catalog, pg_temp AS '$libdir/pg_trickle', 'set_stream_table_partition_retention_wrapper'").await;
    db.execute("SELECT pgtrickle.retention_upgrade_fixture('upgrade_sealed_st', 'RETAIN', 'd', '2026-01-01')").await;
    db.execute("DROP FUNCTION pgtrickle.retention_upgrade_fixture(text,text,text,text)")
        .await;
    db.execute("ALTER EVENT TRIGGER pg_trickle_ddl_tracker DISABLE")
        .await;
    db.execute("ALTER EVENT TRIGGER pg_trickle_drop_tracker DISABLE")
        .await;
    db.execute("ALTER TABLE upgrade_sealed_src DETACH PARTITION upgrade_sealed_old")
        .await;
    db.execute("ALTER EVENT TRIGGER pg_trickle_ddl_tracker ENABLE")
        .await;
    db.execute("ALTER EVENT TRIGGER pg_trickle_drop_tracker ENABLE")
        .await;
    let (sealed_id, hash, source_oid, lower, upper): (i64, i64, i64, i32, i32) = sqlx::query_as("SELECT pgt_id, defining_query_hash, 'upgrade_sealed_src'::regclass::oid::bigint, DATE '2025-01-01' - DATE '2000-01-01', DATE '2026-01-01' - DATE '2000-01-01' FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'upgrade_sealed_st'")
        .fetch_one(&db.pool).await.expect("read sealed fixture identity");
    // Simulate a prior installation with already-sealed aggregate history.
    let sealed = serde_json::json!({
        "version": 1, "mode": "RETAIN", "candidate": {
            "output_column": "d", "bucket": "EXACT", "source_type_oid": 1082,
            "source_oid": source_oid, "source_column": "d"
        }, "cutoff": {"kind": "DATE", "value": upper}, "query_hash": hash,
        "sealed": [{"lower": {"kind": "DATE", "value": lower}, "upper": {"kind": "DATE", "value": upper}}]
    });
    sqlx::query("UPDATE pgtrickle.pgt_dependencies SET column_snapshot = jsonb_set(column_snapshot, '{partition_retention}', $1::jsonb) WHERE pgt_id = $2")
        .bind(sealed).bind(sealed_id).execute(&db.pool).await.expect("install sealed upgrade fixture");
    sqlx::query("UPDATE pgtrickle.pgt_stream_tables SET needs_reinit = false WHERE pgt_id = $1")
        .bind(sealed_id)
        .execute(&db.pool)
        .await
        .expect("mark sealed fixture consistent");
    let before: bool = db.query_scalar("SELECT to_regprocedure('pgtrickle.set_stream_table_partition_retention(text,text,text,text)') IS NULL").await;
    assert!(before);
}

// ══════════════════════════════════════════════════════════════════════
// L10 — Views queryable after upgrade
// ══════════════════════════════════════════════════════════════════════

/// Verify all monitoring views are queryable after ALTER EXTENSION UPDATE.
#[tokio::test]
#[ignore]
async fn test_upgrade_chain_views_queryable() {
    if !upgrade_image_available() {
        return;
    }
    let from_version = std::env::var("PGS_UPGRADE_FROM").unwrap();
    let to_version =
        std::env::var("PGS_UPGRADE_TO").unwrap_or_else(|_| CURRENT_PG_TRICKLE_VERSION.into());

    let db = E2eDb::new_without_extension().await;
    db.execute(&format!(
        "CREATE EXTENSION pg_trickle VERSION '{from_version}' CASCADE"
    ))
    .await;

    // Upgrade
    db.execute(&format!(
        "ALTER EXTENSION pg_trickle UPDATE TO '{to_version}'"
    ))
    .await;

    // All views must be queryable
    let views = vec![
        "pgtrickle.stream_tables_info",
        "pgtrickle.pg_stat_stream_tables",
    ];
    for view in &views {
        let result = sqlx::query(sqlx::AssertSqlSafe(format!("SELECT count(*) FROM {view}")))
            .fetch_one(&db.pool)
            .await;
        assert!(
            result.is_ok(),
            "View {view} not queryable after upgrade: {:?}",
            result.err()
        );
    }
}

// ══════════════════════════════════════════════════════════════════════
// L11 — Event triggers functional after upgrade
// ══════════════════════════════════════════════════════════════════════

/// Verify event triggers are present after ALTER EXTENSION UPDATE.
#[tokio::test]
#[ignore]
async fn test_upgrade_chain_event_triggers_present() {
    if !upgrade_image_available() {
        return;
    }
    let from_version = std::env::var("PGS_UPGRADE_FROM").unwrap();
    let to_version =
        std::env::var("PGS_UPGRADE_TO").unwrap_or_else(|_| CURRENT_PG_TRICKLE_VERSION.into());

    let db = E2eDb::new_without_extension().await;
    db.execute(&format!(
        "CREATE EXTENSION pg_trickle VERSION '{from_version}' CASCADE"
    ))
    .await;

    // Upgrade
    db.execute(&format!(
        "ALTER EXTENSION pg_trickle UPDATE TO '{to_version}'"
    ))
    .await;

    let triggers = vec!["pg_trickle_ddl_tracker", "pg_trickle_drop_tracker"];
    for trigger_name in &triggers {
        let exists: bool = db
            .query_scalar(&format!(
                "SELECT EXISTS( \
                    SELECT 1 FROM pg_event_trigger \
                    WHERE evtname = '{trigger_name}' \
                )"
            ))
            .await;
        assert!(
            exists,
            "Event trigger '{trigger_name}' missing after upgrade"
        );
    }
}

// ══════════════════════════════════════════════════════════════════════
// L12 — Version function reports new version after upgrade
// ══════════════════════════════════════════════════════════════════════

/// Verify pgtrickle.version() matches the new version after upgrade.
#[tokio::test]
#[ignore]
async fn test_upgrade_chain_version_consistency() {
    if !upgrade_image_available() {
        return;
    }
    let from_version = std::env::var("PGS_UPGRADE_FROM").unwrap();
    let to_version =
        std::env::var("PGS_UPGRADE_TO").unwrap_or_else(|_| CURRENT_PG_TRICKLE_VERSION.into());

    // This assertion only holds when the SQL extension version being tested
    // matches the compiled binary version loaded in the container.
    let lib_version = env!("CARGO_PKG_VERSION");
    if to_version != lib_version {
        eprintln!(
            "SKIP: test_upgrade_chain_version_consistency requires SQL version to match \
             binary version ({lib_version}), got PGS_UPGRADE_TO={to_version}"
        );
        return;
    }

    let db = E2eDb::new_without_extension().await;
    db.execute(&format!(
        "CREATE EXTENSION pg_trickle VERSION '{from_version}' CASCADE"
    ))
    .await;

    // Upgrade
    db.execute(&format!(
        "ALTER EXTENSION pg_trickle UPDATE TO '{to_version}'"
    ))
    .await;

    // pg_extension version must match
    let ext_version: String = db
        .query_scalar("SELECT extversion FROM pg_extension WHERE extname = 'pg_trickle'")
        .await;
    assert_eq!(ext_version, to_version);

    // pgtrickle.version() returns the compiled .so version, which always
    // equals CARGO_PKG_VERSION regardless of SQL extension version.
    let fn_version: String = db.query_scalar("SELECT pgtrickle.version()").await;
    assert_eq!(
        fn_version, lib_version,
        "pgtrickle.version() should return the compiled library version"
    );
}

// ══════════════════════════════════════════════════════════════════════
// L13 — Function count matches fresh install after upgrade
// ══════════════════════════════════════════════════════════════════════

/// After upgrading, the number of pgtrickle.* functions should match
/// a fresh CREATE EXTENSION install. This catches functions that are
/// in the full install SQL but missing from the upgrade script.
#[tokio::test]
#[ignore]
async fn test_upgrade_chain_function_parity_with_fresh_install() {
    if !upgrade_image_available() {
        return;
    }
    let from_version = std::env::var("PGS_UPGRADE_FROM").unwrap();
    let to_version =
        std::env::var("PGS_UPGRADE_TO").unwrap_or_else(|_| CURRENT_PG_TRICKLE_VERSION.into());

    let db = E2eDb::new_without_extension().await;

    // Install old version then upgrade
    db.execute(&format!(
        "CREATE EXTENSION pg_trickle VERSION '{from_version}' CASCADE"
    ))
    .await;
    db.execute(&format!(
        "ALTER EXTENSION pg_trickle UPDATE TO '{to_version}'"
    ))
    .await;

    let check_receipt_index = |pool: &sqlx::PgPool| {
        let pool = pool.clone();
        async move {
            let keys: Vec<String> = sqlx::query_scalar(
                "SELECT pg_catalog.pg_get_indexdef(i.indexrelid, k, false) \
                 FROM pg_catalog.pg_index i \
                 CROSS JOIN LATERAL generate_series(1, i.indnkeyatts::int) AS k \
                 WHERE i.indexrelid = 'pgtrickle.pgt_wal_receipts_pending_idx'::regclass \
                   AND i.indisvalid ORDER BY k",
            )
            .fetch_all(&pool)
            .await
            .expect("read WAL receipt index keys");
            assert_eq!(keys, ["source_relid", "status", "receipt_id"]);
        }
    };
    if to_version == "0.111.0" {
        check_receipt_index(&db.pool).await;
    }

    let fetch_routines = |pool: &sqlx::PgPool| {
        let pool = pool.clone();
        async move {
            sqlx::query_as::<_, (String, String, bool, bool, Vec<String>)>(
                "SELECT \
                     p.proname || '(' || COALESCE(pg_catalog.pg_get_function_identity_arguments(p.oid), '') || ')', \
                     p.prokind::text, \
                     p.proisstrict, \
                     p.prosecdef, \
                     COALESCE(p.proargnames, ARRAY[]::text[]) \
                 FROM pg_catalog.pg_proc p \
                 JOIN pg_catalog.pg_namespace n ON p.pronamespace = n.oid \
                 WHERE n.nspname = 'pgtrickle' \
                   AND p.proname NOT LIKE '%__v092' \
                 ORDER BY 1",
            )
            .fetch_all(&pool)
            .await
            .expect("query pgtrickle routines")
        }
    };

    // Count & signature parity after upgrade. v0.93 retains three renamed v0.92
    // signatures so existing OID-bound dependents keep working; fresh
    // installs do not contain those compatibility shims.
    let upgraded_routines = fetch_routines(&db.pool).await;
    let upgraded_sigs: Vec<&str> = upgraded_routines
        .iter()
        .map(|(sig, ..)| sig.as_str())
        .collect();

    // Exercise the pending index on a real upgraded catalog without exposing
    // a future extension version in the package. Once the migration ships,
    // inspect the index installed by ALTER EXTENSION itself.
    let full_index_sql =
        "SELECT pg_get_indexdef('pgtrickle.idx_hist_pgt_completed_full'::regclass)";
    let upgraded_index = if to_version == CURRENT_PG_TRICKLE_VERSION {
        let mut tx = db.pool.begin().await.unwrap();
        if to_version == "0.111.0" {
            let migration = include_str!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/sql/deferred/pg_trickle--0.111.0--0.112.0.sql"
            ));
            sqlx::raw_sql(migration).execute(&mut *tx).await.unwrap();
        }
        let definition: String = sqlx::query_scalar(full_index_sql)
            .fetch_one(&mut *tx)
            .await
            .expect("effective FULL index on upgraded catalog");
        tx.rollback().await.unwrap();
        Some(definition)
    } else {
        None
    };

    // Now do a fresh install *at the same SQL version* for comparison:
    // Drop and recreate to get fresh install counts
    db.execute("DROP EXTENSION pg_trickle CASCADE").await;
    db.execute(&format!(
        "CREATE EXTENSION pg_trickle VERSION '{to_version}' CASCADE"
    ))
    .await;

    if to_version == "0.111.0" {
        check_receipt_index(&db.pool).await;
    }

    if let Some(upgraded) = upgraded_index {
        let fresh: String = db.query_scalar(full_index_sql).await;
        assert_eq!(
            upgraded, fresh,
            "effective FULL index differs after upgrade"
        );
    }

    let fresh_routines = fetch_routines(&db.pool).await;
    let fresh_sigs: Vec<&str> = fresh_routines
        .iter()
        .map(|(sig, ..)| sig.as_str())
        .collect();

    let missing_after_upgrade: Vec<&str> = fresh_sigs
        .iter()
        .copied()
        .filter(|sig| !upgraded_sigs.contains(sig))
        .collect();
    let extra_after_upgrade: Vec<&str> = upgraded_sigs
        .iter()
        .copied()
        .filter(|sig| !fresh_sigs.contains(sig))
        .collect();

    assert_eq!(
        upgraded_sigs.len(),
        fresh_sigs.len(),
        "Upgraded install has {} routine(s) vs fresh install {} \
         (missing_after_upgrade={:?}, extra_after_upgrade={:?})",
        upgraded_sigs.len(),
        fresh_sigs.len(),
        missing_after_upgrade,
        extra_after_upgrade,
    );
    assert!(
        missing_after_upgrade.is_empty() && extra_after_upgrade.is_empty(),
        "Routine signature set mismatch after upgrade: missing={missing_after_upgrade:?}, extra={extra_after_upgrade:?}"
    );
    if matches!(to_version.as_str(), "0.109.0" | "0.110.0" | "0.111.0") {
        assert!(
            !fresh_sigs
                .iter()
                .any(|sig| sig.starts_with("would_replace_stream_table_storage(")),
            "deferred API leaked into v{to_version}"
        );
        assert_eq!(
            upgraded_routines, fresh_routines,
            "v{to_version} upgrade routine metadata (prokind/STRICT/SECURITY DEFINER/argnames) diverged from fresh install"
        );
    }
}

// ══════════════════════════════════════════════════════════════════════
// L14 — v0.87.13 outbox provenance backfill
// ══════════════════════════════════════════════════════════════════════

/// Verify that the v0.87.12 outbox catalog is upgraded only after its live
/// pg_tide object can be identified, and that the identity is persisted.
#[tokio::test]
#[ignore]
async fn test_upgrade_v08713_backfills_outbox_provenance() {
    if !upgrade_image_available()
        || std::env::var("PGS_UPGRADE_FROM").as_deref() != Ok("0.87.12")
        || std::env::var("PGS_UPGRADE_TO").as_deref() != Ok(CURRENT_PG_TRICKLE_VERSION)
    {
        eprintln!("SKIP: requires the 0.87.12 -> 0.87.13 upgrade image");
        return;
    }

    let db = E2eDb::new_without_extension().await;
    db.execute("CREATE EXTENSION pg_trickle VERSION '0.87.12' CASCADE")
        .await;
    db.execute("CREATE EXTENSION pg_tide").await;
    db.execute("CREATE TABLE upgrade_outbox_source (id integer)")
        .await;
    db.execute("SELECT tide.outbox_create('outbox_upgrade_outbox_st', 24, 10000)")
        .await;
    db.execute(
        "INSERT INTO pgtrickle.pgt_outbox_config \
         (stream_table_oid, stream_table_name, tide_outbox_name) \
         VALUES ('public.upgrade_outbox_source'::regclass, \
                 'public.upgrade_outbox_source', 'outbox_upgrade_outbox_st')",
    )
    .await;

    db.execute("ALTER EXTENSION pg_trickle UPDATE TO '0.87.13'")
        .await;

    let matches: bool = db
        .query_scalar(
            "SELECT oc.pg_tide_extension_oid = e.oid \
                    AND oc.pg_tide_version = e.extversion::text \
                    AND oc.tide_outbox_created_at = tc.created_at \
               FROM pgtrickle.pgt_outbox_config oc \
               JOIN pg_catalog.pg_extension e \
                 ON e.extname::text = 'pg_tide' \
               JOIN tide.tide_outbox_config tc \
                 ON tc.outbox_name = oc.tide_outbox_name \
              WHERE oc.stream_table_name = 'public.upgrade_outbox_source'",
        )
        .await;
    assert!(matches, "upgrade must backfill exact pg_tide provenance");
}

// ══════════════════════════════════════════════════════════════════════
// L15 — Upgrade script schema additions verified automatically
// ══════════════════════════════════════════════════════════════════════

/// After upgrading FROM → TO, parse each intermediate upgrade SQL script
/// in the chain and verify that every `CREATE TABLE`, `ADD COLUMN`,
/// `CREATE FUNCTION`, and `CREATE VIEW` it declares actually exists in the
/// database.
///
/// This is data-driven: adding a new `pg_trickle--X--Y.sql` file
/// automatically gets coverage — no new test function required.
#[tokio::test]
#[ignore]
async fn test_upgrade_schema_additions_from_sql() {
    if !upgrade_image_available() {
        return;
    }
    let from_version = std::env::var("PGS_UPGRADE_FROM").unwrap();
    let to_version =
        std::env::var("PGS_UPGRADE_TO").unwrap_or_else(|_| CURRENT_PG_TRICKLE_VERSION.into());

    let db = E2eDb::new_without_extension().await;

    db.execute(&format!(
        "CREATE EXTENSION pg_trickle VERSION '{from_version}' CASCADE"
    ))
    .await;
    db.execute(&format!(
        "ALTER EXTENSION pg_trickle UPDATE TO '{to_version}'"
    ))
    .await;

    // Walk the upgrade chain and collect all intermediate SQL scripts
    let mut current = from_version.clone();
    let mut sql_files: Vec<String> = Vec::new();
    while current != to_version {
        // Find the next step from `current`.
        // Collect all candidates sorted by name so that when multiple scripts
        // start from the same version (e.g. 0.41.0→0.47.0 and 0.41.0→0.48.0)
        // the traversal is deterministic: prefer the smallest next-version hop.
        let prefix = format!("pg_trickle--{}--", current);
        let pattern = format!("sql/{prefix}");
        let mut candidates: Vec<std::fs::DirEntry> = std::fs::read_dir("sql")
            .expect("sql/ directory")
            .filter_map(|e| e.ok())
            .filter(|e| {
                let name = e.file_name().to_string_lossy().to_string();
                name.starts_with(&prefix) && name.ends_with(".sql")
            })
            .collect();
        candidates.sort_by_key(|e| e.file_name());
        if let Some(entry) = candidates.into_iter().next() {
            let name = entry.file_name().to_string_lossy().to_string();
            let next = name
                .strip_prefix(&prefix)
                .unwrap()
                .strip_suffix(".sql")
                .unwrap()
                .to_string();
            sql_files.push(entry.path().to_string_lossy().to_string());
            current = next;
        } else {
            panic!(
                "No upgrade script found for {pattern}*.sql — cannot reach {to_version} from {from_version}"
            );
        }
    }

    eprintln!(
        "Checking schema additions from {} upgrade script(s) ({} → {})",
        sql_files.len(),
        from_version,
        to_version
    );

    // Pre-collect all functions explicitly DROPped anywhere in the upgrade
    // chain.  A function created in step N and then dropped in step M > N
    // will not exist in the final state, so we must skip those assertions.
    // Pattern handles both unquoted (schema.func) and quoted (schema."func") identifiers.
    let dropped_functions: std::collections::HashSet<(String, String)> = sql_files
        .iter()
        .flat_map(|p| {
            let raw = std::fs::read_to_string(p).unwrap_or_default();
            let content: String = raw
                .lines()
                .filter(|l| !l.trim_start().starts_with("--"))
                .collect::<Vec<_>>()
                .join("\n");
            regex_lite::Regex::new(
                r#"(?i)DROP\s+FUNCTION\s+(?:IF\s+EXISTS\s+)?"?(\w+)"?\."?(\w+)"?"#,
            )
            .unwrap()
            .captures_iter(&content)
            .map(|c| {
                (
                    c.get(1).unwrap().as_str().to_lowercase(),
                    c.get(2).unwrap().as_str().to_lowercase(),
                )
            })
            .collect::<Vec<_>>()
        })
        .collect();

    // Pre-collect all tables explicitly DROPped anywhere in the upgrade chain.
    // A table created in step N and then dropped in step M > N will not exist
    // in the final state, so we must skip those assertions.
    // Pattern handles both unquoted (schema.table) and quoted (schema."table") identifiers.
    let dropped_tables: std::collections::HashSet<(String, String)> = sql_files
        .iter()
        .flat_map(|p| {
            let raw = std::fs::read_to_string(p).unwrap_or_default();
            let content: String = raw
                .lines()
                .filter(|l| !l.trim_start().starts_with("--"))
                .collect::<Vec<_>>()
                .join("\n");
            regex_lite::Regex::new(r#"(?i)DROP\s+TABLE\s+(?:IF\s+EXISTS\s+)?"?(\w+)"?\."?(\w+)"?"#)
                .unwrap()
                .captures_iter(&content)
                .map(|c| {
                    (
                        c.get(1).unwrap().as_str().to_lowercase(),
                        c.get(2).unwrap().as_str().to_lowercase(),
                    )
                })
                .collect::<Vec<_>>()
        })
        .collect();

    let mut checks = 0;

    for sql_path in &sql_files {
        let raw =
            std::fs::read_to_string(sql_path).unwrap_or_else(|e| panic!("read {sql_path}: {e}"));
        // Strip single-line SQL comments so commented-out DDL examples don't
        // produce false positives in the regexes below.
        let sql_content: String = raw
            .lines()
            .filter(|l| !l.trim_start().starts_with("--"))
            .collect::<Vec<_>>()
            .join("\n");
        let sql_lower = sql_content.to_lowercase();

        // Extract CREATE TABLE declarations (schema.table)
        // Pattern handles both unquoted (schema.table) and quoted (schema."table") identifiers.
        for cap in regex_lite::Regex::new(
            r#"(?i)CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?"?(\w+)"?\."?(\w+)"?"#,
        )
        .unwrap()
        .captures_iter(&sql_content)
        {
            let schema = cap.get(1).unwrap().as_str().to_lowercase();
            let table = cap.get(2).unwrap().as_str().to_lowercase();
            // Skip tables explicitly dropped later in the same upgrade chain
            if dropped_tables.contains(&(schema.clone(), table.clone())) {
                continue;
            }
            let exists: bool = db
                .query_scalar(&format!(
                    "SELECT EXISTS( \
                        SELECT 1 FROM information_schema.tables \
                        WHERE table_schema = '{schema}' AND table_name = '{table}' \
                    )"
                ))
                .await;
            assert!(
                exists,
                "Table {schema}.{table} declared in {sql_path} not found after upgrade"
            );
            checks += 1;
        }

        // Extract ADD COLUMN declarations
        for cap in regex_lite::Regex::new(r"(?i)ADD\s+COLUMN\s+(?:IF\s+NOT\s+EXISTS\s+)?(\w+)")
            .unwrap()
            .captures_iter(&sql_content)
        {
            let col = cap.get(1).unwrap().as_str().to_lowercase();
            // Find the nearest preceding ALTER TABLE to get the table name
            let col_pos = cap.get(0).unwrap().start();
            let preceding = &sql_lower[..col_pos];
            if let Some(table_cap) = regex_lite::Regex::new(
                r#"(?i)alter\s+table\s+(?:if\s+exists\s+)?"?(\w+)"?\."?(\w+)"?"#,
            )
            .unwrap()
            .captures_iter(preceding)
            .last()
            {
                let schema = table_cap.get(1).unwrap().as_str();
                let table = table_cap.get(2).unwrap().as_str();
                let exists: bool = db
                    .query_scalar(&format!(
                        "SELECT EXISTS( \
                            SELECT 1 FROM information_schema.columns \
                            WHERE table_schema = '{schema}' \
                              AND table_name = '{table}' \
                              AND column_name = '{col}' \
                        )"
                    ))
                    .await;
                assert!(
                    exists,
                    "Column {schema}.{table}.{col} declared in {sql_path} not found after upgrade"
                );
                checks += 1;
            }
        }

        // Extract CREATE [OR REPLACE] FUNCTION declarations
        // Pattern handles both unquoted (schema.func) and quoted (schema."func") identifiers.
        for cap in regex_lite::Regex::new(
            r#"(?i)CREATE\s+(?:OR\s+REPLACE\s+)?FUNCTION\s+"?(\w+)"?\."?(\w+)"?"#,
        )
        .unwrap()
        .captures_iter(&sql_content)
        {
            let schema = cap.get(1).unwrap().as_str().to_lowercase();
            let func = cap.get(2).unwrap().as_str().to_lowercase();
            // Skip functions explicitly dropped later in the same upgrade chain
            if dropped_functions.contains(&(schema.clone(), func.clone())) {
                continue;
            }
            let exists: bool = db
                .query_scalar(&format!(
                    "SELECT EXISTS( \
                        SELECT 1 FROM pg_proc p \
                        JOIN pg_namespace n ON p.pronamespace = n.oid \
                        WHERE n.nspname = '{schema}' AND p.proname = '{func}' \
                    )"
                ))
                .await;
            assert!(
                exists,
                "Function {schema}.{func}() declared in {sql_path} not found after upgrade"
            );
            checks += 1;
        }

        // Extract CREATE [OR REPLACE] VIEW declarations
        // Pattern handles both unquoted (schema.view) and quoted (schema."view") identifiers.
        for cap in regex_lite::Regex::new(
            r#"(?i)CREATE\s+(?:OR\s+REPLACE\s+)?VIEW\s+"?(\w+)"?\."?(\w+)"?"#,
        )
        .unwrap()
        .captures_iter(&sql_content)
        {
            let schema = cap.get(1).unwrap().as_str().to_lowercase();
            let view = cap.get(2).unwrap().as_str().to_lowercase();
            let exists: bool = db
                .query_scalar(&format!(
                    "SELECT EXISTS( \
                        SELECT 1 FROM information_schema.views \
                        WHERE table_schema = '{schema}' AND table_name = '{view}' \
                    )"
                ))
                .await;
            assert!(
                exists,
                "View {schema}.{view} declared in {sql_path} not found after upgrade"
            );
            checks += 1;
        }
    }

    if checks == 0 {
        eprintln!(
            "No schema additions found in upgrade scripts (empty/no-op upgrade) — skipping object checks"
        );
    } else {
        eprintln!("Verified {checks} schema object(s) from upgrade SQL scripts");
    }
}

// ══════════════════════════════════════════════════════════════════════
// TEST-8: v0.19.0-specific catalog integrity checks
// ══════════════════════════════════════════════════════════════════════

/// TEST-8a: Verify DB-3 pgt_schema_version table exists and is seeded.
#[tokio::test]
async fn test_upgrade_schema_version_table_present() {
    let db = E2eDb::new().await.with_extension().await;

    let exists: bool = db
        .query_scalar(
            "SELECT EXISTS( \
                SELECT 1 FROM information_schema.tables \
                WHERE table_schema = 'pgtrickle' AND table_name = 'pgt_schema_version' \
            )",
        )
        .await;
    assert!(
        exists,
        "pgt_schema_version table should exist after install"
    );

    // Should have at least one row (the initial version)
    let count: i64 = db
        .query_scalar("SELECT count(*)::bigint FROM pgtrickle.pgt_schema_version")
        .await;
    assert!(
        count >= 1,
        "pgt_schema_version should be seeded with initial version"
    );
}

/// TEST-8b: Verify DB-2 FK ON DELETE CASCADE on pgt_refresh_history.pgt_id.
/// Dropping a stream table should cascade-delete its refresh history.
#[tokio::test]
async fn test_upgrade_refresh_history_fk_cascade() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE fk_src (id INT PRIMARY KEY, v INT)")
        .await;
    db.execute("INSERT INTO fk_src VALUES (1, 10)").await;
    db.create_st("fk_st", "SELECT id, v FROM fk_src", "1m", "FULL")
        .await;

    // Verify history exists
    let has_history: bool = db
        .query_scalar(
            "SELECT EXISTS(SELECT 1 FROM pgtrickle.pgt_refresh_history \
             WHERE pgt_id = (SELECT pgt_id FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_name = 'fk_st'))",
        )
        .await;
    assert!(has_history, "Refresh history should exist after create");

    // Get pgt_id before drop
    let pgt_id: i64 = db
        .query_scalar("SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'fk_st'")
        .await;

    // Drop the stream table
    db.execute("SELECT pgtrickle.drop_stream_table('fk_st')")
        .await;

    // History should be cascade-deleted
    let orphan_history: bool = db
        .query_scalar(&format!(
            "SELECT EXISTS(SELECT 1 FROM pgtrickle.pgt_refresh_history WHERE pgt_id = {pgt_id})"
        ))
        .await;
    assert!(
        !orphan_history,
        "Refresh history should be cascade-deleted after drop_stream_table"
    );
}

/// TEST-8c: Verify PERF-4 catalog indexes exist.
#[tokio::test]
async fn test_upgrade_v019_catalog_indexes_present() {
    let db = E2eDb::new().await.with_extension().await;

    // idx_pgt_relid on pgt_stream_tables(pgt_relid)
    let relid_idx: bool = db
        .query_scalar(
            "SELECT EXISTS( \
                SELECT 1 FROM pg_indexes \
                WHERE schemaname = 'pgtrickle' AND indexname = 'idx_pgt_relid' \
            )",
        )
        .await;
    assert!(relid_idx, "idx_pgt_relid index should exist");

    // idx_deps_pgt_id on pgt_dependencies(pgt_id)
    let deps_idx: bool = db
        .query_scalar(
            "SELECT EXISTS( \
                SELECT 1 FROM pg_indexes \
                WHERE schemaname = 'pgtrickle' AND indexname = 'idx_deps_pgt_id' \
            )",
        )
        .await;
    assert!(deps_idx, "idx_deps_pgt_id index should exist");
}

/// TEST-v0.78.0: Verify v0.78.0 schema additions exist after upgrade.
///
/// Checks that P-2 (query_complexity_class column) and P-3
/// (pgt_cost_model_summary table) are present after upgrading to 0.78.0.
#[tokio::test]
async fn test_upgrade_v078_catalog_additions() {
    let db = E2eDb::new().await.with_extension().await;

    // P-2: query_complexity_class column on pgt_stream_tables
    let has_complexity_col: bool = db
        .query_scalar(
            "SELECT EXISTS( \
                SELECT 1 FROM information_schema.columns \
                WHERE table_schema = 'pgtrickle' \
                  AND table_name = 'pgt_stream_tables' \
                  AND column_name = 'query_complexity_class' \
            )",
        )
        .await;
    assert!(
        has_complexity_col,
        "query_complexity_class column should exist on pgt_stream_tables"
    );

    // P-3: pgt_cost_model_summary table
    let has_summary_table: bool = db
        .query_scalar(
            "SELECT EXISTS( \
                SELECT 1 FROM information_schema.tables \
                WHERE table_schema = 'pgtrickle' \
                  AND table_name = 'pgt_cost_model_summary' \
            )",
        )
        .await;
    assert!(
        has_summary_table,
        "pgt_cost_model_summary table should exist after v0.78.0 upgrade"
    );

    // P-3: Verify table structure — pgt_id primary key
    let has_pk: bool = db
        .query_scalar(
            "SELECT EXISTS( \
                SELECT 1 FROM information_schema.table_constraints \
                WHERE table_schema = 'pgtrickle' \
                  AND table_name = 'pgt_cost_model_summary' \
                  AND constraint_type = 'PRIMARY KEY' \
            )",
        )
        .await;
    assert!(has_pk, "pgt_cost_model_summary should have a primary key");
}

/// TEST-v0.79.0: Verify v0.79.0 new SQL functions exist after upgrade.
///
/// Checks that A-1 and A-2 convenience functions are present:
///   create_stream_table_fast_append_only()
///   set_stream_table_refresh_policy()
///   set_stream_table_storage_policy()
///   pause_stream_table()
#[tokio::test]
async fn test_upgrade_v079_new_functions() {
    let db = E2eDb::new().await.with_extension().await;

    // All four new v0.79.0 functions should exist in the pgtrickle schema.
    let expected_functions = [
        "create_stream_table_fast_append_only",
        "set_stream_table_refresh_policy",
        "set_stream_table_storage_policy",
        "pause_stream_table",
    ];

    for fn_name in &expected_functions {
        let exists: bool = db
            .query_scalar(&format!(
                "SELECT EXISTS( \
                    SELECT 1 FROM pg_proc p \
                    JOIN pg_namespace n ON n.oid = p.pronamespace \
                    WHERE n.nspname = 'pgtrickle' \
                      AND p.proname = '{fn_name}' \
                )"
            ))
            .await;
        assert!(
            exists,
            "A-1/A-2 (v0.79.0): function pgtrickle.{fn_name}() should exist after upgrade"
        );
    }
}

/// TEST-v0.80.0: Verify v0.80.0 metrics_summary() has new cleanup columns.
///
/// Checks that O-3 cleanup backlog columns are present:
///   cleanup_backlog_count
///   cleanup_blocked_count
#[tokio::test]
async fn test_upgrade_v080_metrics_summary_columns() {
    let db = E2eDb::new().await.with_extension().await;

    // Verify cleanup_backlog_count column is queryable (O-3).
    // The value may be 0 or NULL when pgt_cleanup_status is empty, but
    // the column must exist (query must not fail).
    let _backlog: Option<i64> = db
        .query_scalar_opt("SELECT cleanup_backlog_count FROM pgtrickle.metrics_summary()")
        .await;

    // Verify cleanup_blocked_count column is queryable (O-3).
    let _blocked: Option<i64> = db
        .query_scalar_opt("SELECT cleanup_blocked_count FROM pgtrickle.metrics_summary()")
        .await;
}

#[tokio::test]
#[ignore = "v0.92 upgrade boundary coverage runs in the full upgrade job"]
async fn test_upgrade_preflight_reports_stable_statuses() {
    let db = E2eDb::new().await.with_extension().await;
    let has_stable_shape: bool = db
        .query_scalar(
            "SELECT (report ? 'status')
                    AND (report ? 'safe')
                    AND (report ? 'checks')
               FROM (SELECT pgtrickle.preflight_upgrade()::jsonb AS report) current_report",
        )
        .await;
    assert!(has_stable_shape);
}

#[tokio::test]
#[ignore = "v0.92 upgrade boundary coverage runs in the full upgrade job"]
async fn test_upgrade_quiesce_preserves_pending_deltas() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE v092_upgrade_src (id INT PRIMARY KEY, value TEXT)")
        .await;
    db.execute("INSERT INTO v092_upgrade_src VALUES (1, 'before')")
        .await;
    db.create_st(
        "v092_upgrade_st",
        "SELECT id, value FROM v092_upgrade_src",
        "1m",
        "DIFFERENTIAL",
    )
    .await;
    db.execute("INSERT INTO v092_upgrade_src VALUES (2, 'pending')")
        .await;

    let quiesced: bool = db.query_scalar("SELECT pgtrickle.quiesce(30)").await;
    assert!(quiesced);
    let state: String = db
        .query_scalar("SELECT state FROM pgtrickle.pgt_capture_instance WHERE singleton")
        .await;
    assert_eq!(state, "QUIESCED");

    let resumed: bool = db.query_scalar("SELECT pgtrickle.resume_all()").await;
    assert!(resumed);
    db.refresh_st("v092_upgrade_st").await;
    db.assert_st_matches_query("v092_upgrade_st", "SELECT id, value FROM v092_upgrade_src")
        .await;
}

#[tokio::test]
#[ignore = "v0.92 PostgreSQL major-upgrade coverage runs in the full upgrade job"]
async fn test_upgrade_major_version_active_stream_table_with_pending_deltas() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE v092_major_src (id INT PRIMARY KEY, value INT)")
        .await;
    db.execute("INSERT INTO v092_major_src VALUES (1, 10)")
        .await;
    db.create_st(
        "v092_major_st",
        "SELECT id, value FROM v092_major_src",
        "1m",
        "DIFFERENTIAL",
    )
    .await;
    db.execute("INSERT INTO v092_major_src VALUES (2, 20)")
        .await;

    let preflight: String = db
        .query_scalar("SELECT pgtrickle.preflight_upgrade()")
        .await;
    assert!(preflight.contains("\"checks\""));

    let quiesced: bool = db.query_scalar("SELECT pgtrickle.quiesce(30)").await;
    assert!(quiesced);
    let resumed: bool = db.query_scalar("SELECT pgtrickle.resume_all()").await;
    assert!(resumed);
    db.refresh_st("v092_major_st").await;
    db.assert_st_matches_query("v092_major_st", "SELECT id, value FROM v092_major_src")
        .await;
}

#[cfg(not(feature = "light-e2e"))]
#[tokio::test]
#[ignore]
async fn test_upgrade_v1082_rebuilds_bpchar_identity_before_differential() {
    if !upgrade_image_available()
        || std::env::var("PGS_UPGRADE_FROM").as_deref() != Ok("0.108.1")
        || std::env::var("PGS_UPGRADE_TO").as_deref() != Ok(CURRENT_PG_TRICKLE_VERSION)
    {
        eprintln!("SKIP: requires the 0.108.1 -> current V3 identity upgrade image");
        return;
    }

    let mut db = E2eDb::new_dedicated().await;
    install_historical(&mut db, false).await;
    db.execute("CREATE EXTENSION pg_trickle VERSION '0.108.1' CASCADE")
        .await;
    let installed_version: String = db
        .query_scalar("SELECT extversion FROM pg_extension WHERE extname = 'pg_trickle'")
        .await;
    assert_eq!(installed_version, "0.108.1");
    db.execute("CREATE TABLE bpchar_upgrade_source (key CHAR(8) PRIMARY KEY, value INT NOT NULL)")
        .await;
    db.execute("INSERT INTO bpchar_upgrade_source VALUES (('ab' || chr(9))::bpchar, 1)")
        .await;
    db.execute("SELECT pgtrickle.create_stream_table(name=>'bpchar_upgrade_st', query=>'SELECT key, CASE WHEN value = 0 THEN 1 / value ELSE 100 / value END AS value FROM public.bpchar_upgrade_source', schedule=>'1h', refresh_mode=>'DIFFERENTIAL', orchestration_mode=>'EXTERNAL')").await;
    db.execute("SELECT pgtrickle.create_stream_table(name=>'bpchar_upgrade_downstream', query=>'SELECT key, value FROM public.bpchar_upgrade_st', schedule=>'1h', refresh_mode=>'DIFFERENTIAL', orchestration_mode=>'EXTERNAL')").await;
    refresh_identity_graph(&db, "bpchar_upgrade_downstream").await;
    let consumer: String = db.query_scalar("SELECT consumer_id::text FROM pgtrickle.register_output_delta_consumer('public.bpchar_upgrade_st'::regclass, 'identity-upgrade', (SELECT contract_digest FROM pgtrickle.stream_table_contract('public.bpchar_upgrade_st'::regclass)), 'RESNAPSHOT_REQUIRED')").await;
    let consumer_frontier: i64 = db.query_scalar(&format!("SELECT acknowledged_batch_token FROM pgtrickle.pgt_output_delta_consumers WHERE consumer_id='{consumer}'::uuid")).await;

    let (current_st_version, source_oid, old_ids_are_v2, current_buffer_version): (
        i16,
        i64,
        bool,
        Option<i16>,
    ) = sqlx::query_as(
        "SELECT st.row_identity_version, 'public.bpchar_upgrade_source'::regclass::oid::bigint, \
                (SELECT bool_and(get_byte(__pgt_row_id, 0) = 2) \
                   FROM public.bpchar_upgrade_st), cb.row_identity_version \
         FROM pgtrickle.pgt_stream_tables st \
         LEFT JOIN pgtrickle.pgt_change_buffers cb \
           ON cb.source_kind = 'BASE' \
          AND cb.source_id = 'public.bpchar_upgrade_source'::regclass::oid::bigint \
         WHERE st.pgt_name = 'bpchar_upgrade_st'",
    )
    .fetch_one(&db.pool)
    .await
    .expect("read old persisted identity version");
    assert_eq!(current_st_version, 2);
    assert!(
        old_ids_are_v2,
        "the persisted row identities must be V2 bytes"
    );
    assert_eq!(current_buffer_version, Some(2));
    let (seeded_st_version, seeded_buffer_version): (Option<i16>, Option<i16>) = sqlx::query_as(
        "SELECT st.row_identity_version, cb.row_identity_version \
         FROM pgtrickle.pgt_stream_tables st \
         JOIN pgtrickle.pgt_change_buffers cb \
           ON cb.source_kind = 'BASE' \
          AND cb.source_id = 'public.bpchar_upgrade_source'::regclass::oid::bigint \
         WHERE st.pgt_name = 'bpchar_upgrade_st'",
    )
    .fetch_one(&db.pool)
    .await
    .expect("read seeded legacy identity metadata");
    assert_eq!(
        (seeded_st_version, seeded_buffer_version),
        (Some(2), Some(2))
    );
    db.execute("UPDATE bpchar_upgrade_source SET value = 0")
        .await;
    let buffer = db.change_buffer_table(source_oid).await;
    let (queued_before, queued_bytes_are_v2): (i64, bool) =
        sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT count(*), COALESCE(bool_and(get_byte(__pgt_row_id, 0) = 2), false) \
         FROM {buffer} WHERE action <> 'S'"
        )))
        .fetch_one(&db.pool)
        .await
        .expect("inspect queued V2 CDC changes");
    assert!(
        queued_before > 0,
        "the upgrade fixture must have pending CDC rows"
    );
    assert!(
        queued_bytes_are_v2,
        "queued CDC identities must be V2 bytes"
    );
    install_intermediate(&mut db, true).await;
    db.execute("ALTER EXTENSION pg_trickle UPDATE TO '0.108.2'")
        .await;
    let (st_version, needs_reinit, buffer_version): (Option<i16>, bool, Option<i16>) =
        sqlx::query_as(
            "SELECT st.row_identity_version, st.needs_reinit, cb.row_identity_version \
             FROM pgtrickle.pgt_stream_tables st \
             JOIN pgtrickle.pgt_change_buffers cb \
               ON cb.source_kind = 'BASE' AND cb.source_id = $1 \
             WHERE st.pgt_name = 'bpchar_upgrade_st'",
        )
        .bind(source_oid)
        .fetch_one(&db.pool)
        .await
        .expect("read fail-closed V3 upgrade markers");
    assert_eq!(st_version, None);
    assert!(needs_reinit);
    assert_eq!(buffer_version, Some(3));
    let (queued_after, queued_bytes_are_v2): (i64, bool) =
        sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT count(*), COALESCE(bool_and(get_byte(__pgt_row_id, 0) = 2), false) \
         FROM {buffer} WHERE action <> 'S'"
        )))
        .fetch_one(&db.pool)
        .await
        .expect("inspect queued changes after migration");
    assert_eq!(queued_after, queued_before);
    assert!(
        queued_bytes_are_v2,
        "migration must preserve queued V2 bytes"
    );

    prepare_intermediate_scheduler(
        &mut db,
        "'public.bpchar_upgrade_st','public.bpchar_upgrade_downstream'",
    )
    .await;
    install_candidate(&mut db, true).await;
    db.execute(UPDATE_TO_CURRENT).await;
    db.execute("SELECT pgtrickle.resume_all()").await;
    db.execute("SELECT pgtrickle.rebuild_cdc_triggers()").await;

    let failed_rebuild = db
        .try_execute("SELECT * FROM pgtrickle.refresh_graph_strict(ARRAY['public.bpchar_upgrade_downstream'::regclass], (SELECT graph_digest FROM pgtrickle.graph_contract(ARRAY['public.bpchar_upgrade_downstream'::regclass])), 'ALLOW')")
        .await
        .expect_err("a failing defining query must not complete the rebuild");
    assert!(
        failed_rebuild
            .as_database_error()
            .is_some_and(|error| error.code().as_deref() == Some("22012")),
        "the first rebuild must fail for division by zero"
    );
    let (st_version, needs_reinit): (Option<i16>, bool) = sqlx::query_as(
        "SELECT row_identity_version, needs_reinit FROM pgtrickle.pgt_stream_tables \
         WHERE pgt_name = 'bpchar_upgrade_st'",
    )
    .fetch_one(&db.pool)
    .await
    .expect("confirm failed rebuild remains stale");
    assert_eq!(st_version, None);
    assert!(needs_reinit);
    let queued_after_failure: i64 = db
        .query_scalar(&format!(
            "SELECT count(*) FROM {buffer} WHERE action <> 'S'"
        ))
        .await;
    assert_eq!(queued_after_failure, queued_before);

    db.execute("UPDATE bpchar_upgrade_source SET value = 2")
        .await;
    db.execute("INSERT INTO bpchar_upgrade_source VALUES ('ab', 4)")
        .await;
    refresh_identity_graph(&db, "bpchar_upgrade_downstream").await;
    let (st_version, needs_reinit): (Option<i16>, bool) = sqlx::query_as(
        "SELECT row_identity_version, needs_reinit FROM pgtrickle.pgt_stream_tables \
         WHERE pgt_name = 'bpchar_upgrade_st'",
    )
    .fetch_one(&db.pool)
    .await
    .expect("read successful rebuild markers");
    assert_eq!(st_version, Some(3));
    assert!(!needs_reinit);
    let distinct_ids: i64 = db
        .query_scalar("SELECT count(DISTINCT __pgt_row_id) FROM public.bpchar_upgrade_st")
        .await;
    assert_eq!(
        distinct_ids, 2,
        "the V3 rebuild must retain both bpchar keys"
    );
    db.assert_st_matches_query(
        "public.bpchar_upgrade_st",
        "SELECT key, CASE WHEN value = 0 THEN 1 / value ELSE 100 / value END AS value \
         FROM public.bpchar_upgrade_source",
    )
    .await;
    db.assert_st_matches_query(
        "public.bpchar_upgrade_downstream",
        "SELECT key, CASE WHEN value = 0 THEN 1 / value ELSE 100 / value END AS value FROM public.bpchar_upgrade_source",
    )
    .await;

    db.execute("UPDATE bpchar_upgrade_source SET value = 5 WHERE key = 'ab'")
        .await;
    refresh_identity_graph(&db, "bpchar_upgrade_downstream").await;
    db.assert_st_matches_query(
        "public.bpchar_upgrade_st",
        "SELECT key, CASE WHEN value = 0 THEN 1 / value ELSE 100 / value END AS value \
         FROM public.bpchar_upgrade_source",
    )
    .await;
    db.assert_st_matches_query(
        "public.bpchar_upgrade_downstream",
        "SELECT key, CASE WHEN value = 0 THEN 1 / value ELSE 100 / value END AS value FROM public.bpchar_upgrade_source",
    )
    .await;
    let after_frontier: i64 = db.query_scalar(&format!("SELECT acknowledged_batch_token FROM pgtrickle.pgt_output_delta_consumers WHERE consumer_id='{consumer}'::uuid")).await;
    assert_eq!(after_frontier, consumer_frontier);
    affected_historical_identity_scenario().await;
}

#[tokio::test]
#[ignore]
async fn test_upgrade_v1083_preserves_intersect_private_state_for_differential() {
    if !upgrade_image_available()
        || std::env::var("PGS_UPGRADE_FROM").as_deref() != Ok("0.108.3")
        || std::env::var("PGS_UPGRADE_TO").as_deref() != Ok(CURRENT_PG_TRICKLE_VERSION)
    {
        eprintln!("SKIP: requires the 0.108.3 -> current INTERSECT state upgrade image");
        return;
    }

    let db = E2eDb::new_without_extension().await;
    db.execute("CREATE EXTENSION pg_trickle VERSION '0.108.3' CASCADE")
        .await;
    db.execute("CREATE TABLE isect_upgrade_a (id INT PRIMARY KEY, val INT NOT NULL)")
        .await;
    db.execute("CREATE TABLE isect_upgrade_b (id INT PRIMARY KEY, val INT NOT NULL)")
        .await;
    db.execute("INSERT INTO isect_upgrade_a VALUES (1, 7), (2, 7), (3, 8)")
        .await;
    db.execute("INSERT INTO isect_upgrade_b VALUES (1, 7), (2, 8)")
        .await;
    let query = "SELECT val FROM isect_upgrade_a INTERSECT SELECT val FROM isect_upgrade_b";
    db.create_st("isect_upgrade_st", query, "1m", "FULL").await;
    db.refresh_st_with_retry("isect_upgrade_st").await;
    db.assert_st_matches_query("isect_upgrade_st", query).await;

    let pgt_id: i64 = db
        .query_scalar(
            "SELECT pgt_id FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_name = 'isect_upgrade_st'",
        )
        .await;
    let state_relation = format!("pgtrickle.\"__pgt_setop_state_{pgt_id}\"");
    let state_oid_before: i64 = db
        .query_scalar(&format!("SELECT '{state_relation}'::regclass::oid::bigint"))
        .await;
    let initial_counts: (i64, i64) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT __pgt_count_l, __pgt_count_r FROM {state_relation} WHERE val = 7"
    )))
    .fetch_one(&db.pool)
    .await
    .expect("read pre-upgrade private counts");
    assert_eq!(initial_counts, (2, 1));

    db.execute(UPDATE_TO_CURRENT).await;
    let installed_version: String = db
        .query_scalar("SELECT extversion FROM pg_extension WHERE extname = 'pg_trickle'")
        .await;
    assert_eq!(installed_version, CURRENT_PG_TRICKLE_VERSION);
    let state_oid_after: i64 = db
        .query_scalar(&format!("SELECT '{state_relation}'::regclass::oid::bigint"))
        .await;
    assert_eq!(
        state_oid_after, state_oid_before,
        "upgrade keeps state binding"
    );
    let catalogued_states: i64 = db
        .query_scalar(&format!(
            "SELECT count(*) FROM pgtrickle.pgt_set_operation_states \
             WHERE pgt_id = {pgt_id} AND state_relid = {state_oid_before} \
               AND operation = 'INTERSECT' AND is_all = false"
        ))
        .await;
    assert_eq!(
        catalogued_states, 1,
        "upgrade preserves the state registry row"
    );

    db.execute(
        "SELECT pgtrickle.alter_stream_table(\
             'isect_upgrade_st', refresh_mode => 'DIFFERENTIAL')",
    )
    .await;
    db.execute("DELETE FROM isect_upgrade_a WHERE val = 7")
        .await;
    db.refresh_st_with_retry("isect_upgrade_st").await;
    e2e::oracle::assert_effective_refresh_mode(&db, "isect_upgrade_st", "DIFFERENTIAL")
        .await
        .unwrap();
    db.assert_st_matches_query("isect_upgrade_st", query).await;
    let hidden_counts: (i64, i64) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT __pgt_count_l, __pgt_count_r FROM {state_relation} WHERE val = 7"
    )))
    .fetch_one(&db.pool)
    .await
    .expect("read preserved invisible private counts");
    assert_eq!(hidden_counts, (0, 1));

    db.execute("INSERT INTO isect_upgrade_a VALUES (4, 7)")
        .await;
    db.refresh_st_with_retry("isect_upgrade_st").await;
    e2e::oracle::assert_effective_refresh_mode(&db, "isect_upgrade_st", "DIFFERENTIAL")
        .await
        .unwrap();
    db.assert_st_matches_query("isect_upgrade_st", query).await;
    let visible_counts: (i64, i64) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT __pgt_count_l, __pgt_count_r FROM {state_relation} WHERE val = 7"
    )))
    .fetch_one(&db.pool)
    .await
    .expect("read post-upgrade reintroduced private counts");
    assert_eq!(visible_counts, (1, 1));
}

#[tokio::test]
#[ignore]
async fn test_upgrade_v109_catalog_parity_and_dependent_views() {
    if !upgrade_image_available() {
        return;
    }
    let from_version = std::env::var("PGS_UPGRADE_FROM").unwrap();
    let to_version =
        std::env::var("PGS_UPGRADE_TO").unwrap_or_else(|_| CURRENT_PG_TRICKLE_VERSION.into());
    if !matches!(to_version.as_str(), "0.109.0" | "0.110.0" | "0.111.0") {
        return;
    }

    let db = E2eDb::new_without_extension().await;
    db.execute(&format!(
        "CREATE EXTENSION pg_trickle VERSION '{from_version}' CASCADE"
    ))
    .await;

    // Create a dependent user view on stream_tables_info BEFORE upgrading so we
    // verify CREATE OR REPLACE VIEW preserves existing dependent views without DROP.
    db.execute(
        "CREATE VIEW public.dep_stream_tables_view AS \
         SELECT pgt_id, pgt_name, stale FROM pgtrickle.stream_tables_info",
    )
    .await;

    db.execute(&format!(
        "ALTER EXTENSION pg_trickle UPDATE TO '{to_version}'"
    ))
    .await;

    // 1. Create a stream table post-upgrade and verify dependent view survived intact
    //    while stream_tables_info exposes all 5 new v0.109.0 columns.
    db.execute("CREATE TABLE public.v109_parity_src (id int PRIMARY KEY, val int NOT NULL)")
        .await;
    db.execute("INSERT INTO public.v109_parity_src VALUES (1, 10), (2, 20)")
        .await;
    db.create_st(
        "v109_parity_st",
        "SELECT id, val FROM public.v109_parity_src",
        "calculated",
        "FULL",
    )
    .await;

    let dep_st_name: String = db
        .query_scalar(
            "SELECT pgt_name FROM public.dep_stream_tables_view WHERE pgt_name = 'v109_parity_st'",
        )
        .await;
    assert_eq!(dep_st_name, "v109_parity_st");

    let new_cols: Vec<(i32, String)> = sqlx::query_as(
        "SELECT a.attnum::int, a.attname::text \
         FROM pg_catalog.pg_attribute a \
         JOIN pg_catalog.pg_class c ON c.oid = a.attrelid \
         JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname = 'pgtrickle' \
           AND c.relname = 'stream_tables_info' \
           AND a.attnum > 0 \
           AND NOT a.attisdropped \
         ORDER BY a.attnum",
    )
    .fetch_all(&db.pool)
    .await
    .expect("read stream_tables_info columns");
    let expected_tail: Vec<String> = new_cols
        .iter()
        .rev()
        .take(5)
        .map(|(_, name)| name.clone())
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect();
    assert_eq!(
        expected_tail,
        vec![
            "recovery_generation",
            "ann_refresh_epoch",
            "ann_churn_generation",
            "ann_churn_operations",
            "fuse_over_ceiling_cycles",
        ],
        "stream_tables_info must append the five v0.109.0 columns in canonical order"
    );

    // 2. Shadow FULL API functions/procedure belong to extension and enforce ACLs.
    for (kind_sig, fn_sig) in [
        ("FUNCTION", "pgtrickle.start_shadow_full_refresh(text)"),
        ("FUNCTION", "pgtrickle.shadow_build_status()"),
        (
            "PROCEDURE",
            "pgtrickle.refresh_stream_table_concurrent(text)",
        ),
        ("FUNCTION", "pgtrickle.cancel_shadow_refresh(text)"),
    ] {
        let is_ext_member: bool = sqlx::query_scalar(
            "SELECT EXISTS ( \
                 SELECT 1 FROM pg_catalog.pg_depend d \
                 JOIN pg_catalog.pg_extension e ON e.oid = d.refobjid \
                 WHERE e.extname = 'pg_trickle' \
                   AND d.deptype = 'e' \
                   AND d.objid = to_regprocedure($1) \
             )",
        )
        .bind(fn_sig)
        .fetch_one(&db.pool)
        .await
        .expect("check extension membership");
        assert!(
            is_ext_member,
            "{kind_sig} {fn_sig} must belong to pg_trickle extension"
        );

        let public_exec: bool =
            sqlx::query_scalar("SELECT has_function_privilege('public', $1, 'EXECUTE')")
                .bind(fn_sig)
                .fetch_one(&db.pool)
                .await
                .expect("check PUBLIC execute privilege");
        assert!(!public_exec, "PUBLIC must not execute {fn_sig}");

        let op_exec: bool = sqlx::query_scalar(
            "SELECT has_function_privilege('pgtrickle_operator', $1, 'EXECUTE')",
        )
        .bind(fn_sig)
        .fetch_one(&db.pool)
        .await
        .expect("check pgtrickle_operator execute privilege");
        assert!(op_exec, "pgtrickle_operator must execute {fn_sig}");
    }

    // v0.109.0 containment (#1519): shadow FULL execution is explicitly
    // disabled in shipping packages while the v0.109.0 schema/API surface and
    // synchronous locked FULL refresh remain operational post-upgrade.
    let concurrent_err = db
        .try_execute("CALL pgtrickle.refresh_stream_table_concurrent('v109_parity_st')")
        .await
        .expect_err("refresh_stream_table_concurrent must be contained in v0.109.0");
    assert!(
        concurrent_err.to_string().contains("v0.109.0"),
        "expected explicit v0.109.0 containment error, got: {concurrent_err}"
    );
    let shadow_rows: i64 = db
        .query_scalar(
            "SELECT count(*) FROM pgtrickle.shadow_build_status() \
             WHERE pgt_name = 'v109_parity_st'",
        )
        .await;
    assert_eq!(
        shadow_rows, 0,
        "contained call must not create shadow builds"
    );
    db.execute("SELECT pgtrickle.refresh_stream_table('v109_parity_st')")
        .await;

    // 3. Centroid NULL-handling and STRICT/parameter semantics work cleanly post-upgrade:
    //    - STRICT functions (_centroid_initialization_sql) return NULL cleanly without invoking Rust
    //    - Non-STRICT Option helpers (_centroid_init_raw via _centroid_init) receive NULL and raise explicit invalid-delta error
    //    - Non-STRICT _centroid_rebase_reason returns 'INVALID_STATE' for NULL sums/magnitudes
    let null_init_sql: Option<String> = db
        .query_scalar("SELECT pgtrickle._centroid_initialization_sql(NULL)")
        .await;
    assert_eq!(null_init_sql, None);
    let err = db
        .try_execute("SELECT pgtrickle._centroid_init(NULL, 3)")
        .await
        .expect_err("non-STRICT _centroid_init(NULL, 3) should reject NULL delta cleanly");
    assert!(
        err.to_string().contains("invalid delta"),
        "expected 'invalid delta' error, got: {err}"
    );
    let invalid_rebase: String = db
        .query_scalar("SELECT pgtrickle._centroid_rebase_reason(1, 1, 1, NULL, NULL)")
        .await;
    assert_eq!(invalid_rebase, "INVALID_STATE");

    // 3b. In-place repair script preserves all _centroid_* OIDs and dependent views
    //     (including OID-bound aggregate + scalar centroid consumers).
    db.execute("CREATE TABLE public.v109_vec_src (v real[])")
        .await;
    db.execute("INSERT INTO public.v109_vec_src VALUES ('{1,2}'::real[])")
        .await;
    db.execute(
        "CREATE VIEW public.dep_centroid_view AS \
         SELECT pgtrickle._centroid_init(pgtrickle._centroid_delta(v, 1::smallint), 2) AS state \
         FROM public.v109_vec_src",
    )
    .await;
    let centroid_oids_before: Vec<(i64, String)> = sqlx::query_as(
        "SELECT p.oid::bigint, p.proname::text \
         FROM pg_catalog.pg_proc p \
         JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace \
         WHERE n.nspname = 'pgtrickle' AND p.proname LIKE '_centroid%' \
         ORDER BY 1",
    )
    .fetch_all(&db.pool)
    .await
    .expect("read centroid OIDs before repair");
    assert!(!centroid_oids_before.is_empty());

    // The historical repair is version-locked. Compare the current upgrade untouched.
    if to_version == "0.109.0" {
        sqlx::raw_sql(include_str!("../scripts/repair_v01090_upgrade.sql"))
            .execute(&db.pool)
            .await
            .expect("execute in-place repair_v01090_upgrade.sql");
    }

    let centroid_oids_after: Vec<(i64, String)> = sqlx::query_as(
        "SELECT p.oid::bigint, p.proname::text \
         FROM pg_catalog.pg_proc p \
         JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace \
         WHERE n.nspname = 'pgtrickle' AND p.proname LIKE '_centroid%' \
         ORDER BY 1",
    )
    .fetch_all(&db.pool)
    .await
    .expect("read centroid OIDs after repair");
    assert_eq!(
        centroid_oids_before, centroid_oids_after,
        "the installed catalog must preserve every _centroid* routine OID in place"
    );
    let centroid_len: Option<i32> = db
        .query_scalar("SELECT array_length(state, 1) FROM public.dep_centroid_view")
        .await;
    assert_eq!(centroid_len, Some(7));

    // 4. Snapshot upgraded catalog metadata (excluding legacy v0.92 shims)
    //    and verify exact parity with fresh install,
    //    including routine implementations, C symbols/library refs, and aggregate bindings.
    type RoutineSnapshot = (
        String,
        String,
        bool,
        bool,
        Vec<String>,
        Vec<String>,
        Vec<String>,
        String,
    );
    let fetch_routine_snapshots = |pool: &sqlx::PgPool| {
        let pool = pool.clone();
        async move {
            sqlx::query_as::<_, RoutineSnapshot>(
                "SELECT \
                     p.proname || '(' || COALESCE(pg_catalog.pg_get_function_identity_arguments(p.oid), '') || ')', \
                     p.prokind::text, \
                     p.proisstrict, \
                     p.prosecdef, \
                     COALESCE(p.proargnames, ARRAY[]::text[]), \
                     COALESCE(p.proconfig, ARRAY[]::text[]), \
                     COALESCE( \
                         ARRAY( \
                             SELECT acl::text FROM pg_catalog.unnest(p.proacl) AS acl ORDER BY 1 \
                         ), \
                         ARRAY['<DEFAULT>']::text[] \
                     ), \
                     l.lanname::text || ':' || \
                     CASE \
                         WHEN l.lanname = 'c' THEN pg_catalog.regexp_replace(COALESCE(p.probin, ''), '^\\$libdir/', '') \
                         ELSE '' \
                     END || ':' || \
                     CASE \
                         WHEN p.prokind = 'a' THEN \
                             agg.aggkind::text || '|' || agg.aggnumdirectargs::text || '|' || \
                             CASE WHEN agg.aggtransfn <> 0 THEN agg.aggtransfn::pg_catalog.regprocedure::text ELSE '' END || '|' || \
                             CASE WHEN agg.aggfinalfn <> 0 THEN agg.aggfinalfn::pg_catalog.regprocedure::text ELSE '' END || '|' || \
                             COALESCE(agg.agginitval, '') \
                         WHEN l.lanname = 'c' THEN pg_catalog.btrim(p.prosrc) \
                         ELSE pg_catalog.regexp_replace(pg_catalog.btrim(p.prosrc), '\\s+', ' ', 'g') \
                     END \
                 FROM pg_catalog.pg_proc p \
                 JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace \
                 JOIN pg_catalog.pg_language l ON l.oid = p.prolang \
                 LEFT JOIN pg_catalog.pg_aggregate agg ON agg.aggfnoid = p.oid \
                 WHERE n.nspname = 'pgtrickle' \
                   AND p.proname NOT LIKE '%__v092' \
                 ORDER BY 1",
            )
            .fetch_all(&pool)
            .await
            .expect("fetch routine snapshots")
        }
    };
    let fetch_view_cols = |pool: &sqlx::PgPool| {
        let pool = pool.clone();
        async move {
            sqlx::query_as::<_, (String, i32, String, String)>(
                "SELECT \
                     c.relname::text, \
                     a.attnum::int, \
                     a.attname::text, \
                     pg_catalog.format_type(a.atttypid, a.atttypmod)::text \
                 FROM pg_catalog.pg_class c \
                 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
                 JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid \
                 WHERE n.nspname = 'pgtrickle' \
                   AND c.relkind = 'v' \
                   AND a.attnum > 0 \
                   AND NOT a.attisdropped \
                 ORDER BY 1, 2",
            )
            .fetch_all(&pool)
            .await
            .expect("fetch view column snapshots")
        }
    };

    let upgraded_routines = fetch_routine_snapshots(&db.pool).await;
    let upgraded_view_cols = fetch_view_cols(&db.pool).await;

    db.execute("DROP VIEW public.dep_centroid_view").await;
    db.execute("DROP VIEW public.dep_stream_tables_view").await;
    db.execute("DROP EXTENSION pg_trickle CASCADE").await;
    db.execute(&format!(
        "CREATE EXTENSION pg_trickle VERSION '{to_version}' CASCADE"
    ))
    .await;

    let fresh_routines = fetch_routine_snapshots(&db.pool).await;
    let fresh_view_cols = fetch_view_cols(&db.pool).await;

    assert_eq!(
        upgraded_view_cols, fresh_view_cols,
        "upgraded pgtrickle views diverged from fresh {to_version} install"
    );
    assert_eq!(
        upgraded_routines, fresh_routines,
        "upgraded pgtrickle routines (signatures/STRICT/SECURITY DEFINER/argnames/ACLs) diverged from fresh {to_version} install"
    );
}

#[tokio::test]
async fn test_upgrade_rebuild_row_id_indexes_migration_and_safety() {
    let db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;

    db.execute("CREATE TABLE mig_src (id INT PRIMARY KEY, payload TEXT NOT NULL)")
        .await;
    db.execute("INSERT INTO mig_src VALUES (1, 'seed')").await;
    db.execute("CREATE TABLE mig_imm_src (id INT PRIMARY KEY, payload TEXT NOT NULL)")
        .await;
    db.execute("INSERT INTO mig_imm_src VALUES (1, 'imm-seed')")
        .await;
    db.execute("CREATE TABLE mig_keyless (id INT NOT NULL, payload TEXT NOT NULL)")
        .await;
    db.execute("INSERT INTO mig_keyless VALUES (1, 'keyless-seed')")
        .await;
    db.execute(
        "CREATE TABLE mig_grp_src (id INT PRIMARY KEY, grp TEXT NOT NULL, payload TEXT NOT NULL)",
    )
    .await;
    db.execute("INSERT INTO mig_grp_src VALUES (1, 'g1', 'grp-seed')")
        .await;
    db.execute("CREATE TABLE mig_safe_src (id INT PRIMARY KEY, val INT NOT NULL)")
        .await;
    db.execute("INSERT INTO mig_safe_src VALUES (1, 42)").await;
    db.execute("CREATE TABLE mig_manual_src (id INT PRIMARY KEY, payload TEXT NOT NULL)")
        .await;
    db.execute("INSERT INTO mig_manual_src VALUES (1, 'manual-seed')")
        .await;
    db.execute("CREATE TABLE mig_user_keep_src (id INT PRIMARY KEY, payload TEXT NOT NULL)")
        .await;
    db.execute("INSERT INTO mig_user_keep_src VALUES (1, 'keep-seed')")
        .await;

    db.create_st(
        "mig_st_diff",
        "SELECT id, payload FROM mig_src",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.create_st(
        "mig_st_full",
        "SELECT id, payload FROM mig_src",
        "1h",
        "FULL",
    )
    .await;
    db.execute(
        "SELECT pgtrickle.create_stream_table('mig_st_imm', 'SELECT id, payload FROM mig_imm_src', NULL, 'IMMEDIATE')",
    )
    .await;
    db.create_st(
        "mig_st_keyless",
        "SELECT id, payload FROM mig_keyless",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.execute(
        "SELECT pgtrickle.create_stream_table('mig_st_part', 'SELECT id, payload FROM mig_src', '1h', 'DIFFERENTIAL', partition_by => 'id')",
    )
    .await;
    db.create_st(
        "mig_st_probe_grp",
        "SELECT grp, MAX(payload) AS max_payload FROM mig_grp_src GROUP BY grp",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.create_st(
        "mig_st_safe",
        "SELECT id, val FROM mig_safe_src",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.create_st(
        "mig_st_manual",
        "SELECT id, payload FROM mig_manual_src",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.create_st(
        "mig_st_user_keep",
        "SELECT id, payload FROM mig_user_keep_src",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.create_st(
        "mig_st_downstream",
        "SELECT id, length(payload) AS payload_len FROM mig_st_diff",
        "1h",
        "DIFFERENTIAL",
    )
    .await;

    db.execute("SELECT pgtrickle.stream_table_to_publication('mig_st_diff')")
        .await;

    // Simulate legacy 0.108.3 / un-migrated 0.109.0 covering indexes,
    // including a renamed index to prove catalog-based (not name-only) detection.
    db.execute("ALTER TABLE mig_st_diff REPLICA IDENTITY DEFAULT")
        .await;
    db.execute("DROP INDEX mig_st_diff_row_id_idx").await;
    db.execute(
        "CREATE UNIQUE INDEX mig_st_diff_legacy_renamed ON mig_st_diff (__pgt_row_id) INCLUDE (id, payload)",
    )
    .await;
    db.execute("ALTER TABLE mig_st_diff REPLICA IDENTITY USING INDEX mig_st_diff_legacy_renamed")
        .await;

    db.execute("DROP INDEX mig_st_full_row_id_idx").await;
    db.execute(
        "CREATE INDEX mig_st_full_row_id_idx ON mig_st_full (pgtrickle.row_probe_v1(__pgt_row_id)) INCLUDE (id, payload)",
    )
    .await;

    db.execute("ALTER TABLE mig_st_imm REPLICA IDENTITY DEFAULT")
        .await;
    db.execute("DROP INDEX mig_st_imm_row_id_idx").await;
    db.execute(
        "CREATE UNIQUE INDEX mig_st_imm_row_id_idx ON mig_st_imm (__pgt_row_id) INCLUDE (id, payload)",
    )
    .await;
    db.execute("ALTER TABLE mig_st_imm REPLICA IDENTITY USING INDEX mig_st_imm_row_id_idx")
        .await;

    db.execute("DROP INDEX mig_st_keyless_row_id_idx").await;
    db.execute(
        "CREATE INDEX mig_st_keyless_row_id_idx ON mig_st_keyless (pgtrickle.row_probe_v1(__pgt_row_id)) INCLUDE (id, payload)",
    )
    .await;

    db.execute("DROP INDEX mig_st_part_row_id_idx").await;
    db.execute(
        "CREATE INDEX mig_st_part_row_id_idx ON mig_st_part (__pgt_row_id) INCLUDE (id, payload)",
    )
    .await;

    db.execute("DROP INDEX mig_st_probe_grp_row_id_idx").await;
    db.execute(
        "CREATE INDEX mig_st_probe_grp_row_id_idx ON mig_st_probe_grp (pgtrickle.row_probe_v1(__pgt_row_id)) INCLUDE (grp, max_payload)",
    )
    .await;

    // Unrelated user indexes and a non-stream table with a *_row_id_idx index.
    db.execute("CREATE INDEX user_covering_on_id ON mig_st_user_keep (id) INCLUDE (payload)")
        .await;
    db.execute("CREATE INDEX user_partial_rid ON mig_st_diff (__pgt_row_id) WHERE id > 0")
        .await;
    db.execute("CREATE INDEX user_multi_rid ON mig_st_diff (__pgt_row_id, id)")
        .await;
    db.execute("CREATE TABLE plain_non_stream (id INT, __pgt_row_id BYTEA, payload TEXT)")
        .await;
    db.execute(
        "CREATE INDEX plain_non_stream_row_id_idx ON plain_non_stream (__pgt_row_id) INCLUDE (payload)",
    )
    .await;

    let preserved_oids_before: Vec<(String, i64, i64)> = sqlx::query_as(
        "SELECT c.relname::text, c.oid::bigint, pg_relation_filenode(c.oid)::bigint \
         FROM pg_class c \
         WHERE c.relname IN (\
             'mig_st_safe_row_id_idx', \
             'mig_st_manual_row_id_idx', \
             'user_covering_on_id', \
             'user_partial_rid', \
             'user_multi_rid', \
             'plain_non_stream_row_id_idx' \
         ) \
         ORDER BY 1",
    )
    .fetch_all(&db.pool)
    .await
    .expect("read preserved index identities");
    assert_eq!(preserved_oids_before.len(), 6);

    let frontier_before: String = db
        .query_scalar(
            "SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'mig_st_diff'",
        )
        .await;
    let pub_count_before: i64 = db
        .query_scalar("SELECT count(*) FROM pg_publication_tables WHERE tablename = 'mig_st_diff'")
        .await;
    assert_eq!(pub_count_before, 1);

    // 1. Verify transactional rollback leaves pre-migration state intact.
    let mut conn = db.pool.acquire().await.expect("acquire rollback conn");
    sqlx::query("BEGIN").execute(&mut *conn).await.unwrap();
    let tx_report: String = sqlx::query_scalar("SELECT pgtrickle.rebuild_row_id_indexes()")
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    let tx_json: serde_json::Value = serde_json::from_str(&tx_report).unwrap();
    assert_eq!(tx_json["indexes_replaced"], 6);
    let in_tx_natts: i16 = sqlx::query_scalar(
        "SELECT indnatts FROM pg_index WHERE indexrelid = 'public.mig_st_diff_legacy_renamed'::regclass",
    )
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert_eq!(in_tx_natts, 1);
    sqlx::query("ROLLBACK").execute(&mut *conn).await.unwrap();
    drop(conn);

    let post_rollback_natts: i16 = db
        .query_scalar(
            "SELECT indnatts FROM pg_index WHERE indexrelid = 'public.mig_st_diff_legacy_renamed'::regclass",
        )
        .await;
    assert_eq!(
        post_rollback_natts, 3,
        "rollback must restore legacy INCLUDE index"
    );

    // 2. Execute migration and verify summary, preservation, and idempotency.
    let report_str: String = db
        .query_scalar("SELECT pgtrickle.rebuild_row_id_indexes()")
        .await;
    let report: serde_json::Value = serde_json::from_str(&report_str).unwrap();
    assert_eq!(report["status"], "ok");
    assert_eq!(report["indexes_replaced"], 6);
    assert_eq!(report["indexes_preserved"], 2);

    let second_report_str: String = db
        .query_scalar("SELECT pgtrickle.rebuild_row_id_indexes()")
        .await;
    let second_report: serde_json::Value = serde_json::from_str(&second_report_str).unwrap();
    assert_eq!(second_report["indexes_replaced"], 0);
    assert_eq!(second_report["indexes_preserved"], 2);

    let preserved_oids_after: Vec<(String, i64, i64)> = sqlx::query_as(
        "SELECT c.relname::text, c.oid::bigint, pg_relation_filenode(c.oid)::bigint \
         FROM pg_class c \
         WHERE c.relname IN (\
             'mig_st_safe_row_id_idx', \
             'mig_st_manual_row_id_idx', \
             'user_covering_on_id', \
             'user_partial_rid', \
             'user_multi_rid', \
             'plain_non_stream_row_id_idx' \
         ) \
         ORDER BY 1",
    )
    .fetch_all(&db.pool)
    .await
    .expect("read preserved index identities after migration");
    assert_eq!(
        preserved_oids_before, preserved_oids_after,
        "safe, manually repaired, unrelated user, and non-stream indexes must remain untouched"
    );

    let safe_natts: i16 = db
        .query_scalar(
            "SELECT indnatts FROM pg_index WHERE indexrelid = 'public.mig_st_safe_row_id_idx'::regclass",
        )
        .await;
    assert_eq!(safe_natts, 3, "safe covering index must retain INCLUDE");

    // Verify upgraded indexes match key expression, uniqueness, and replica identity.
    let migrated_shapes: Vec<(String, i16, i16, bool, bool, String, String)> = sqlx::query_as(
        "SELECT idx.relname::text, i.indnatts, i.indnkeyatts, i.indisunique, i.indisreplident, \
                tbl.relreplident::text, pg_catalog.pg_get_indexdef(i.indexrelid, 1, true) \
         FROM pg_index i \
         JOIN pg_class idx ON idx.oid = i.indexrelid \
         JOIN pg_class tbl ON tbl.oid = i.indrelid \
         WHERE idx.relname IN (\
             'mig_st_diff_legacy_renamed', \
             'mig_st_full_row_id_idx', \
             'mig_st_imm_row_id_idx', \
             'mig_st_keyless_row_id_idx', \
             'mig_st_part_row_id_idx', \
             'mig_st_probe_grp_row_id_idx' \
         ) \
         ORDER BY 1",
    )
    .fetch_all(&db.pool)
    .await
    .expect("inspect migrated index shapes");
    assert_eq!(
        migrated_shapes,
        vec![
            (
                "mig_st_diff_legacy_renamed".into(),
                1,
                1,
                true,
                true,
                "i".into(),
                "__pgt_row_id".into()
            ),
            (
                "mig_st_full_row_id_idx".into(),
                1,
                1,
                false,
                false,
                "f".into(),
                "pgtrickle.row_probe_v1(__pgt_row_id)".into()
            ),
            (
                "mig_st_imm_row_id_idx".into(),
                1,
                1,
                true,
                true,
                "i".into(),
                "__pgt_row_id".into()
            ),
            (
                "mig_st_keyless_row_id_idx".into(),
                1,
                1,
                false,
                false,
                "f".into(),
                "pgtrickle.row_probe_v1(__pgt_row_id)".into()
            ),
            (
                "mig_st_part_row_id_idx".into(),
                1,
                1,
                false,
                false,
                "f".into(),
                "__pgt_row_id".into()
            ),
            (
                "mig_st_probe_grp_row_id_idx".into(),
                1,
                1,
                false,
                false,
                "f".into(),
                "pgtrickle.row_probe_v1(__pgt_row_id)".into()
            ),
        ]
    );

    // Partition child index must also be non-covering.
    let part_child_max_natts: i16 = db
        .query_scalar(
            "SELECT max(ci.indnatts) FROM pg_inherits inh \
             JOIN pg_index ci ON ci.indexrelid = inh.inhrelid \
             WHERE inh.inhparent = 'public.mig_st_part_row_id_idx'::regclass",
        )
        .await;
    assert_eq!(part_child_max_natts, 1);

    let frontier_after: String = db
        .query_scalar(
            "SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'mig_st_diff'",
        )
        .await;
    assert_eq!(frontier_before, frontier_after);
    let pub_count_after: i64 = db
        .query_scalar("SELECT count(*) FROM pg_publication_tables WHERE tablename = 'mig_st_diff'")
        .await;
    assert_eq!(pub_count_after, 1);

    // 3. Insert & update poorly compressible 32 KiB text payloads and verify
    //    FULL, DIFFERENTIAL, IMMEDIATE, keyless, partitioned, probe, and downstream CDC.
    db.execute(
        "INSERT INTO mig_src SELECT 2, string_agg(md5(g::text), '') FROM generate_series(1, 1024) g",
    )
    .await;
    db.execute(
        "INSERT INTO mig_imm_src SELECT 2, string_agg(md5(g::text), '') FROM generate_series(1, 1024) g",
    )
    .await;
    db.execute(
        "INSERT INTO mig_keyless SELECT 2, string_agg(md5(g::text), '') FROM generate_series(1, 1024) g",
    )
    .await;
    db.execute(
        "INSERT INTO mig_grp_src SELECT 2, 'g2', string_agg(md5(g::text), '') FROM generate_series(1, 1024) g",
    )
    .await;

    for st in [
        "mig_st_diff",
        "mig_st_full",
        "mig_st_keyless",
        "mig_st_part",
        "mig_st_probe_grp",
        "mig_st_downstream",
    ] {
        db.refresh_st_with_retry(st).await;
    }

    // Update 32 KiB row to a second poorly compressible 32 KiB payload.
    db.execute(
        "UPDATE mig_src SET payload = (SELECT string_agg(md5((g + 5000)::text), '') FROM generate_series(1, 1024) g) WHERE id = 2",
    )
    .await;
    db.execute(
        "UPDATE mig_imm_src SET payload = (SELECT string_agg(md5((g + 5000)::text), '') FROM generate_series(1, 1024) g) WHERE id = 2",
    )
    .await;
    db.execute(
        "UPDATE mig_keyless SET payload = (SELECT string_agg(md5((g + 5000)::text), '') FROM generate_series(1, 1024) g) WHERE id = 2",
    )
    .await;
    db.execute(
        "UPDATE mig_grp_src SET payload = (SELECT string_agg(md5((g + 5000)::text), '') FROM generate_series(1, 1024) g) WHERE id = 2",
    )
    .await;

    for st in [
        "mig_st_diff",
        "mig_st_full",
        "mig_st_keyless",
        "mig_st_part",
        "mig_st_probe_grp",
        "mig_st_downstream",
    ] {
        db.refresh_st_with_retry(st).await;
    }

    db.assert_st_matches_query("mig_st_diff", "SELECT id, payload FROM mig_src")
        .await;
    db.assert_st_matches_query("mig_st_full", "SELECT id, payload FROM mig_src")
        .await;
    db.assert_st_matches_query("mig_st_imm", "SELECT id, payload FROM mig_imm_src")
        .await;
    db.assert_st_matches_query("mig_st_keyless", "SELECT id, payload FROM mig_keyless")
        .await;
    db.assert_st_matches_query("mig_st_part", "SELECT id, payload FROM mig_src")
        .await;
    db.assert_st_matches_query(
        "mig_st_probe_grp",
        "SELECT grp, MAX(payload) AS max_payload FROM mig_grp_src GROUP BY grp",
    )
    .await;
    db.assert_st_matches_query(
        "mig_st_downstream",
        "SELECT id, length(payload) AS payload_len FROM mig_st_diff",
    )
    .await;

    let max_len: i32 = db
        .query_scalar("SELECT max(payload_len) FROM mig_st_downstream")
        .await;
    assert_eq!(max_len, 32768);
}

#[cfg(not(feature = "light-e2e"))]
#[tokio::test]
#[ignore]
async fn test_upgrade_replaces_legacy_covering_indexes_from_01083_and_01090() {
    let from_version = match std::env::var("PGS_UPGRADE_FROM") {
        Ok(v) if v == "0.108.3" || v == "0.109.0" => v,
        _ => {
            eprintln!("SKIP: requires PGS_UPGRADE_FROM=0.108.3 or 0.109.0");
            return;
        }
    };
    if std::env::var("PGS_UPGRADE_TO").as_deref() != Ok(CURRENT_PG_TRICKLE_VERSION) {
        return;
    }

    let mut db = E2eDb::new_dedicated().await;
    install_historical(&mut db, false).await;
    db.execute(&format!(
        "CREATE EXTENSION pg_trickle VERSION '{from_version}' CASCADE"
    ))
    .await;
    let installed: String = db.query_scalar("SELECT pgtrickle.version()").await;
    assert_eq!(installed, from_version);

    db.execute_seq(&[
        "CREATE TABLE upg_cov_src (id INT PRIMARY KEY, payload TEXT NOT NULL)",
        "INSERT INTO upg_cov_src VALUES (1, 'init')",
        "CREATE TABLE upg_cov_imm_src (id INT PRIMARY KEY, payload TEXT NOT NULL)",
        "INSERT INTO upg_cov_imm_src VALUES (1, 'imm-init')",
        "CREATE TABLE upg_cov_keyless_src (id INT NOT NULL, payload TEXT NOT NULL)",
        "INSERT INTO upg_cov_keyless_src VALUES (1, 'keyless-init')",
        "CREATE TABLE upg_cov_safe_src (id INT PRIMARY KEY, val INT NOT NULL)",
        "INSERT INTO upg_cov_safe_src VALUES (1, 7)",
    ])
    .await;

    db.create_st(
        "upg_cov_diff",
        "SELECT id, payload FROM upg_cov_src",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.create_st(
        "upg_cov_full",
        "SELECT id, payload FROM upg_cov_src",
        "1h",
        "FULL",
    )
    .await;
    db.execute(
        "SELECT pgtrickle.create_stream_table('upg_cov_imm', 'SELECT id, payload FROM upg_cov_imm_src', NULL, 'IMMEDIATE')",
    )
    .await;
    db.create_st(
        "upg_cov_keyless",
        "SELECT id, payload FROM upg_cov_keyless_src",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.execute(
        "SELECT pgtrickle.create_stream_table('upg_cov_part', 'SELECT id, payload FROM upg_cov_src', '1h', 'DIFFERENTIAL', partition_by => 'id')",
    )
    .await;
    db.create_st(
        "upg_cov_safe",
        "SELECT id, val FROM upg_cov_safe_src",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.create_st(
        "upg_cov_downstream",
        "SELECT id, length(payload) AS payload_len FROM upg_cov_diff",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.execute("SELECT pgtrickle.stream_table_to_publication('upg_cov_diff')")
        .await;
    db.execute("CREATE INDEX upg_cov_user_partial ON upg_cov_diff (__pgt_row_id) WHERE id > 0")
        .await;

    if from_version == "0.109.0" {
        // Fresh 0.109.0 tables are already bounded; simulate legacy 0.108.3
        // covering indexes left behind after an earlier 0.108.3 -> 0.109.0 upgrade.
        for (tbl, idx, unique, key, repl) in [
            (
                "upg_cov_diff",
                "upg_cov_diff_row_id_idx",
                true,
                "__pgt_row_id",
                true,
            ),
            (
                "upg_cov_full",
                "upg_cov_full_row_id_idx",
                false,
                "pgtrickle.row_probe_v1(__pgt_row_id)",
                false,
            ),
            (
                "upg_cov_imm",
                "upg_cov_imm_row_id_idx",
                true,
                "__pgt_row_id",
                true,
            ),
            (
                "upg_cov_keyless",
                "upg_cov_keyless_row_id_idx",
                false,
                "pgtrickle.row_probe_v1(__pgt_row_id)",
                false,
            ),
            (
                "upg_cov_part",
                "upg_cov_part_row_id_idx",
                false,
                "__pgt_row_id",
                false,
            ),
        ] {
            if repl {
                db.execute(&format!("ALTER TABLE {tbl} REPLICA IDENTITY DEFAULT"))
                    .await;
            }
            db.execute(&format!("DROP INDEX {idx}")).await;
            let uniq = if unique { "UNIQUE " } else { "" };
            db.execute(&format!(
                "CREATE {uniq}INDEX {idx} ON {tbl} ({key}) INCLUDE (id, payload)"
            ))
            .await;
            if repl {
                db.execute(&format!(
                    "ALTER TABLE {tbl} REPLICA IDENTITY USING INDEX {idx}"
                ))
                .await;
            }
        }
    }

    // Confirm legacy unsafe INCLUDE is present and fails on 32 KiB payload pre-upgrade.
    let pre_natts: i16 = db
        .query_scalar(
            "SELECT indnatts FROM pg_index WHERE indexrelid = 'public.upg_cov_diff_row_id_idx'::regclass",
        )
        .await;
    assert_eq!(pre_natts, 3);
    let err_before = db
        .try_execute(
            "INSERT INTO upg_cov_imm_src SELECT 2, string_agg(md5(g::text), '') FROM generate_series(1, 1024) g",
        )
        .await
        .expect_err("32 KiB payload must fail before migration");
    assert!(
        err_before.to_string().contains("index row requires")
            || err_before.to_string().contains("maximum size"),
        "unexpected pre-upgrade error: {err_before}"
    );

    let safe_before: (i64, i64) = sqlx::query_as(
        "SELECT oid::bigint, pg_relation_filenode(oid)::bigint \
         FROM pg_class WHERE relname = 'upg_cov_safe_row_id_idx'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let user_before: (i64, i64) = sqlx::query_as(
        "SELECT oid::bigint, pg_relation_filenode(oid)::bigint \
         FROM pg_class WHERE relname = 'upg_cov_user_partial'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();

    install_candidate(&mut db, true).await;

    // Verify transactional rollback of ALTER EXTENSION UPDATE restores old catalog & indexes.
    let mut conn = db.pool.acquire().await.unwrap();
    sqlx::query("BEGIN").execute(&mut *conn).await.unwrap();
    sqlx::query(UPDATE_TO_CURRENT)
        .execute(&mut *conn)
        .await
        .unwrap();
    sqlx::query("ROLLBACK").execute(&mut *conn).await.unwrap();
    drop(conn);
    let rolled_back_ver: String = db
        .query_scalar("SELECT extversion FROM pg_extension WHERE extname = 'pg_trickle'")
        .await;
    assert_eq!(rolled_back_ver, from_version);

    // Apply upgrade and resume capture.
    db.execute(UPDATE_TO_CURRENT).await;
    db.execute("SELECT pgtrickle.resume_all()").await;
    db.execute("SELECT pgtrickle.rebuild_cdc_triggers()").await;

    // Verify upgraded indexes satisfy boundedness criteria and match fresh install.
    for idx in [
        "upg_cov_diff_row_id_idx",
        "upg_cov_full_row_id_idx",
        "upg_cov_imm_row_id_idx",
        "upg_cov_keyless_row_id_idx",
        "upg_cov_part_row_id_idx",
    ] {
        let natts: i16 = db
            .query_scalar(&format!(
                "SELECT indnatts FROM pg_index WHERE indexrelid = 'public.{idx}'::regclass"
            ))
            .await;
        assert_eq!(natts, 1, "{idx} must no longer have INCLUDE columns");
    }

    let safe_after: (i64, i64) = sqlx::query_as(
        "SELECT oid::bigint, pg_relation_filenode(oid)::bigint \
         FROM pg_class WHERE relname = 'upg_cov_safe_row_id_idx'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        safe_before, safe_after,
        "safe covering index must stay unchanged"
    );

    let user_after: (i64, i64) = sqlx::query_as(
        "SELECT oid::bigint, pg_relation_filenode(oid)::bigint \
         FROM pg_class WHERE relname = 'upg_cov_user_partial'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        user_before, user_after,
        "unrelated user index must stay unchanged"
    );

    // Idempotency check.
    let idem_report: String = db
        .query_scalar("SELECT pgtrickle.rebuild_row_id_indexes()")
        .await;
    let idem_json: serde_json::Value = serde_json::from_str(&idem_report).unwrap();
    assert_eq!(idem_json["indexes_replaced"], 0);

    // 32 KiB insert, update, and refresh across FULL, DIFFERENTIAL, IMMEDIATE, keyless, partitioned, downstream.
    db.execute(
        "INSERT INTO upg_cov_src SELECT 2, string_agg(md5(g::text), '') FROM generate_series(1, 1024) g",
    )
    .await;
    db.execute(
        "INSERT INTO upg_cov_imm_src SELECT 2, string_agg(md5(g::text), '') FROM generate_series(1, 1024) g",
    )
    .await;
    db.execute(
        "INSERT INTO upg_cov_keyless_src SELECT 2, string_agg(md5(g::text), '') FROM generate_series(1, 1024) g",
    )
    .await;
    for st in [
        "upg_cov_diff",
        "upg_cov_full",
        "upg_cov_keyless",
        "upg_cov_part",
        "upg_cov_downstream",
    ] {
        db.refresh_st_with_retry(st).await;
    }

    db.execute(
        "UPDATE upg_cov_src SET payload = (SELECT string_agg(md5((g + 7000)::text), '') FROM generate_series(1, 1024) g) WHERE id = 2",
    )
    .await;
    db.execute(
        "UPDATE upg_cov_imm_src SET payload = (SELECT string_agg(md5((g + 7000)::text), '') FROM generate_series(1, 1024) g) WHERE id = 2",
    )
    .await;
    db.execute(
        "UPDATE upg_cov_keyless_src SET payload = (SELECT string_agg(md5((g + 7000)::text), '') FROM generate_series(1, 1024) g) WHERE id = 2",
    )
    .await;
    for st in [
        "upg_cov_diff",
        "upg_cov_full",
        "upg_cov_keyless",
        "upg_cov_part",
        "upg_cov_downstream",
    ] {
        db.refresh_st_with_retry(st).await;
    }

    db.assert_st_matches_query("upg_cov_diff", "SELECT id, payload FROM upg_cov_src")
        .await;
    db.assert_st_matches_query("upg_cov_full", "SELECT id, payload FROM upg_cov_src")
        .await;
    db.assert_st_matches_query("upg_cov_imm", "SELECT id, payload FROM upg_cov_imm_src")
        .await;
    db.assert_st_matches_query(
        "upg_cov_keyless",
        "SELECT id, payload FROM upg_cov_keyless_src",
    )
    .await;
    db.assert_st_matches_query("upg_cov_part", "SELECT id, payload FROM upg_cov_src")
        .await;
    db.assert_st_matches_query(
        "upg_cov_downstream",
        "SELECT id, length(payload) AS payload_len FROM upg_cov_diff",
    )
    .await;
}

#[tokio::test]
#[ignore]
async fn test_upgrade_chain_immediate_nested_join_union_all_issue_1762() {
    if !upgrade_image_available() {
        return;
    }
    let from_version = std::env::var("PGS_UPGRADE_FROM").unwrap();
    let to_version =
        std::env::var("PGS_UPGRADE_TO").unwrap_or_else(|_| CURRENT_PG_TRICKLE_VERSION.into());
    let lib_version = env!("CARGO_PKG_VERSION");
    if to_version != lib_version {
        eprintln!(
            "SKIP: requires SQL version to match binary version ({lib_version}), got PGS_UPGRADE_TO={to_version}"
        );
        return;
    }

    let db = E2eDb::new_without_extension().await;
    db.execute(&format!(
        "CREATE EXTENSION pg_trickle VERSION '{from_version}' CASCADE"
    ))
    .await;

    db.execute_seq(&[
        "CREATE TABLE upg_org (id uuid PRIMARY KEY, name text NOT NULL)",
        "CREATE TABLE upg_prod (id uuid PRIMARY KEY, meta json NOT NULL, props jsonb NOT NULL DEFAULT '{}'::jsonb)",
        "CREATE TABLE upg_mem (id uuid PRIMARY KEY, org_id uuid NOT NULL, prod_id uuid NOT NULL)",
        "CREATE TABLE upg_other (id uuid PRIMARY KEY, meta json NOT NULL, props jsonb NOT NULL DEFAULT '{}'::jsonb)",
    ])
    .await;

    let o1 = "20000000-0000-0000-0000-000000000001";
    let p1 = "20000000-0000-0000-0000-000000000010";
    let p2 = "20000000-0000-0000-0000-000000000011";
    let m1 = "20000000-0000-0000-0000-000000000100";
    let m2 = "20000000-0000-0000-0000-000000000101";

    db.execute_seq(&[
        &format!("INSERT INTO upg_org VALUES ('{o1}', 'acme')"),
        &format!(
            "INSERT INTO upg_prod VALUES ('{p1}', '{{\"k\":\"v1\"}}', '{{\"k\":\"v1\"}}'::jsonb)"
        ),
        &format!("INSERT INTO upg_mem VALUES ('{m1}', '{o1}', '{p1}')"),
    ])
    .await;

    let pre_upgrade_query = "
        SELECT o.id::text || ':' || p.id::text AS computed_id,
               p.props::text AS payload
        FROM upg_mem m
        JOIN upg_org o ON o.id = m.org_id
        JOIN upg_prod p ON p.id = m.prod_id
        UNION ALL
        SELECT x.id::text AS computed_id,
               x.props::text AS payload
        FROM upg_other x
    ";
    // In single-binary upgrade images (`pg_trickle_upgrade_e2e`), pre-V3 SQL
    // schemas (`0.106.1`) do not yet contain `pgtrickle.encode_row_id_v3`, so
    // pre-upgrade `create_stream_table` only runs when the installed SQL
    // version already exposes it (e.g. `0.110.0 -> 0.111.0`).
    let has_v3_row_id: bool = db
        .query_scalar(
            "SELECT count(*) > 0 FROM pg_proc \
             WHERE proname = 'encode_row_id_v3' AND pronamespace = 'pgtrickle'::regnamespace",
        )
        .await;
    if has_v3_row_id {
        db.execute(&format!(
            "SELECT pgtrickle.create_stream_table('upg_pre_imm_1762_st', $${pre_upgrade_query}$$, NULL, 'IMMEDIATE')"
        ))
        .await;
    }

    db.execute(&format!(
        "ALTER EXTENSION pg_trickle UPDATE TO '{to_version}'"
    ))
    .await;

    let query = "
        SELECT o.id::text || ':' || p.id::text AS computed_id,
               p.meta::text AS payload
        FROM upg_mem m
        JOIN upg_org o ON o.id = m.org_id
        JOIN upg_prod p ON p.id = m.prod_id
        UNION ALL
        SELECT x.id::text AS computed_id,
               x.meta::text AS payload
        FROM upg_other x
    ";

    db.execute(&format!(
        "SELECT pgtrickle.create_stream_table('upg_imm_1762_st', $${query}$$, NULL, 'IMMEDIATE')"
    ))
    .await;
    db.create_st("upg_diff_1762_st", query, "1m", "DIFFERENTIAL")
        .await;

    db.execute("DELETE FROM upg_other WHERE false").await;
    db.execute(&format!(
        "INSERT INTO upg_prod VALUES ('{p2}', '{{\"k\":\"v2\"}}', '{{\"k\":\"v2\"}}'::jsonb)"
    ))
    .await;
    db.execute(&format!(
        "INSERT INTO upg_mem VALUES ('{m2}', '{o1}', '{p2}')"
    ))
    .await;
    db.execute(&format!(
        "UPDATE upg_prod SET meta = '{{\"k\":\"v1-u\"}}', props = '{{\"k\":\"v1-u\"}}'::jsonb WHERE id = '{p1}'"
    ))
    .await;

    if has_v3_row_id {
        db.assert_st_matches_query("upg_pre_imm_1762_st", pre_upgrade_query)
            .await;
    }
    db.assert_st_matches_query("upg_imm_1762_st", query).await;
    db.try_execute_with_config(
        &[
            "SET pg_trickle.refresh_strategy = 'differential'",
            "SET pg_trickle.differential_max_change_ratio = 0",
        ],
        "SELECT pgtrickle.refresh_stream_table('upg_diff_1762_st')",
    )
    .await
    .expect("upgraded DIFFERENTIAL refresh must succeed");
    let (diff_action, diff_fallback): (String, bool) = sqlx::query_as(
        "SELECT h.action, h.was_full_fallback \
         FROM pgtrickle.pgt_refresh_history h \
         JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) \
         WHERE st.pgt_name = 'upg_diff_1762_st' \
         ORDER BY h.refresh_id DESC LIMIT 1",
    )
    .fetch_one(&db.pool)
    .await
    .expect("read upgrade differential refresh history");
    assert_eq!(diff_action, "DIFFERENTIAL");
    assert!(!diff_fallback);
    db.assert_st_matches_query("upg_diff_1762_st", query).await;
}

/// Preserve the published v0.111.0 window bug across a library replacement,
/// then verify that an explicit rebuild repairs both a stream and its consumer.
#[cfg(not(feature = "light-e2e"))]
#[tokio::test]
#[ignore = "requires the verified v0.111.0 package and a current candidate package"]
async fn test_upgrade_v0111_stale_grouped_window_requires_reinitialize() {
    async fn refresh_differential(db: &E2eDb, table: &str) {
        let sql = format!("SELECT pgtrickle.refresh_stream_table('{table}')");
        db.execute_seq(&["SET pg_trickle.refresh_strategy = 'differential'", &sql])
            .await;
    }

    async fn matches_expected(db: &E2eDb, table: &str) -> bool {
        db.query_scalar(&format!(
            "SELECT NOT EXISTS (\
                (SELECT k, grp, total, r FROM {table} EXCEPT ALL \
                 SELECT k, grp, total, r FROM grouped_expected) \
                UNION ALL \
                (SELECT k, grp, total, r FROM grouped_expected EXCEPT ALL \
                 SELECT k, grp, total, r FROM {table}))"
        ))
        .await
    }

    async fn source_lsns(db: &E2eDb) -> String {
        db.query_scalar(
            "SELECT (SELECT jsonb_object_agg(key, value->>'lsn') FROM jsonb_each(frontier->'sources'))::text \
             FROM pgtrickle.pgt_stream_tables WHERE pgt_schema = 'public' AND pgt_name = 'grouped_mapped'",
        )
        .await
    }

    async fn pending_changes_after_frontier(db: &E2eDb, table: &str) -> i64 {
        let (pgt_id, frontier): (i64, serde_json::Value) = sqlx::query_as(
            "SELECT pgt_id, frontier FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_schema = 'public' AND pgt_name = $1",
        )
        .bind(table)
        .fetch_one(&db.pool)
        .await
        .expect("read consumer frontier");
        let sources: Vec<(String, String, i64)> = sqlx::query_as(
            "SELECT cb.buffer_key, cb.source_kind, cb.source_id \
             FROM pgtrickle.pgt_dependencies d \
             JOIN pgtrickle.pgt_change_buffers cb ON \
                  (cb.source_kind = 'BASE' AND cb.source_id = d.source_relid::bigint) \
               OR (cb.source_kind = 'STREAM_TABLE' AND cb.source_id = \
                   (SELECT upstream.pgt_id FROM pgtrickle.pgt_stream_tables upstream \
                    WHERE upstream.pgt_relid = d.source_relid)) \
             WHERE d.pgt_id = $1",
        )
        .bind(pgt_id)
        .fetch_all(&db.pool)
        .await
        .expect("read consumer source buffers");

        let mut pending = 0;
        for (buffer_key, source_kind, source_id) in sources {
            let frontier_key = if source_kind == "BASE" {
                source_id.to_string()
            } else {
                format!("pgt_{source_id}")
            };
            let lsn = frontier["sources"][frontier_key]["lsn"]
                .as_str()
                .expect("consumer frontier contains each source");
            let buffer: String = sqlx::query_scalar(
                "SELECT format('%I.%I', \
                        COALESCE(NULLIF(current_setting('pg_trickle.change_buffer_schema', true), ''), \
                                 'pgtrickle_changes'), $1)",
            )
            .bind(buffer_key)
            .fetch_one(&db.pool)
            .await
            .expect("qualify source buffer");
            pending += sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
                "SELECT count(*)::bigint FROM {buffer} WHERE lsn > $1::pg_lsn"
            )))
            .bind(lsn)
            .fetch_one(&db.pool)
            .await
            .expect("count records beyond consumer frontier");
        }
        pending
    }

    let historical = std::env::var("PGS_UPGRADE_V0111_DIR")
        .expect("set PGS_UPGRADE_V0111_DIR to the verified v0.111.0 package");
    let candidate = std::env::var("PGT_EXTENSION_DIR")
        .expect("set PGT_EXTENSION_DIR to the packaged candidate extension");
    let mut db = E2eDb::new_dedicated().await;
    db.execute("DROP EXTENSION IF EXISTS pg_trickle CASCADE")
        .await;
    switch_upgrade_files(
        &mut db,
        &format!("{historical}/lib/pg_trickle.so"),
        &format!("{historical}/extension"),
        false,
    )
    .await;
    db.execute("CREATE EXTENSION pg_trickle VERSION '0.111.0' CASCADE")
        .await;
    db.execute_seq(&[
        "CREATE TABLE grouped_source (id int PRIMARY KEY, grp text, k text, v int)",
        "INSERT INTO grouped_source VALUES (1,'A','p',3),(2,'A','q',3),(3,NULL,'p',2),(4,'B','q',4)",
        "CREATE VIEW grouped_expected AS SELECT grp AS k, k AS grp, sum(v) AS total, rank() OVER (PARTITION BY grp ORDER BY sum(v) DESC, k) AS r FROM grouped_source GROUP BY grp,k",
    ])
    .await;
    db.create_st(
        "grouped_mapped",
        "SELECT grp AS k, k AS grp, sum(v) AS total, rank() OVER (PARTITION BY grp ORDER BY sum(v) DESC, k) AS r FROM grouped_source GROUP BY grp,k",
        "24h",
        "DIFFERENTIAL",
    )
    .await;
    db.create_st(
        "grouped_consumer",
        "SELECT k, grp, total, r FROM grouped_mapped",
        "24h",
        "DIFFERENTIAL",
    )
    .await;
    db.execute("UPDATE grouped_source SET grp = NULL WHERE id = 2")
        .await;
    refresh_differential(&db, "grouped_mapped").await;
    refresh_differential(&db, "grouped_consumer").await;
    let historical_count: i64 = db.query_scalar("SELECT count(*) FROM grouped_mapped").await;
    assert_eq!(
        historical_count, 5,
        "v0.111.0 must reproduce the published stale row"
    );
    assert!(!matches_expected(&db, "grouped_mapped").await);
    assert!(!matches_expected(&db, "grouped_consumer").await);

    switch_upgrade_files(
        &mut db,
        &format!("{candidate}/usr/lib/postgresql/18/lib/pg_trickle.so"),
        &format!("{candidate}/usr/share/postgresql/18/extension"),
        true,
    )
    .await;
    e2e::attest_release_installation(db.container_id());
    let candidate_loaded: bool = db
        .query_scalar(
            "SELECT extversion = '0.111.0' AND pgtrickle.version() = extversion \
         FROM pg_extension WHERE extname = 'pg_trickle'",
        )
        .await;
    assert!(
        candidate_loaded,
        "the candidate library must preserve the installed v0.111.0 catalog"
    );
    db.execute("SELECT pgtrickle.resume_all()").await;
    let before_noop = source_lsns(&db).await;
    let pending_before = pending_changes_after_frontier(&db, "grouped_mapped").await
        + pending_changes_after_frontier(&db, "grouped_consumer").await;
    refresh_differential(&db, "grouped_mapped").await;
    refresh_differential(&db, "grouped_consumer").await;
    let (action, status, fallback): (String, String, bool) = sqlx::query_as(
        "SELECT h.action, h.status, h.was_full_fallback FROM pgtrickle.pgt_refresh_history h \
         JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
         WHERE s.pgt_name = 'grouped_mapped' ORDER BY refresh_id DESC LIMIT 1",
    )
    .fetch_one(&db.pool)
    .await
    .expect("read no-change refresh history");
    assert_eq!(
        (action.as_str(), status.as_str(), fallback),
        ("NO_DATA", "COMPLETED", false)
    );
    assert!(
        !matches_expected(&db, "grouped_mapped").await,
        "no-change differential refresh must not conceal stale committed rows"
    );
    let after_noop = source_lsns(&db).await;
    let pending_after = pending_changes_after_frontier(&db, "grouped_mapped").await
        + pending_changes_after_frontier(&db, "grouped_consumer").await;
    assert_eq!(
        before_noop, after_noop,
        "no-op refresh must not advance the source frontier"
    );
    assert_eq!(
        pending_before, 0,
        "the old state has no unconsumed CDC rows"
    );
    assert_eq!(
        pending_after, 0,
        "the no-change refresh leaves no unconsumed CDC rows"
    );
    assert!(
        !matches_expected(&db, "grouped_consumer").await,
        "no-change differential refresh must leave the downstream's stale rows visible"
    );

    db.execute("SELECT pgtrickle.reinitialize_stream_table('grouped_mapped')")
        .await;
    refresh_differential(&db, "grouped_mapped").await;
    db.execute("SELECT pgtrickle.reinitialize_stream_table('grouped_consumer')")
        .await;
    refresh_differential(&db, "grouped_consumer").await;
    assert!(matches_expected(&db, "grouped_mapped").await);
    assert!(matches_expected(&db, "grouped_consumer").await);
    let both_reinitialized: bool = db.query_scalar(
        "WITH latest AS (\
             SELECT DISTINCT ON (s.pgt_name) s.pgt_name, h.action, h.status, h.merge_strategy_used \
             FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
             WHERE s.pgt_name IN ('grouped_mapped', 'grouped_consumer') ORDER BY s.pgt_name, h.refresh_id DESC \
         ) SELECT count(*) = 2 AND bool_and(action = 'REINITIALIZE' AND status = 'COMPLETED' AND merge_strategy_used = 'FULL') FROM latest",
    ).await;
    assert!(
        both_reinitialized,
        "the root and downstream must each record a completed protected rebuild"
    );

    db.execute("UPDATE grouped_source SET v = 4 WHERE id = 1")
        .await;
    refresh_differential(&db, "grouped_mapped").await;
    refresh_differential(&db, "grouped_consumer").await;
    assert!(matches_expected(&db, "grouped_mapped").await);
    assert!(matches_expected(&db, "grouped_consumer").await);
    let latest_is_differential: bool = db.query_scalar(
        "SELECT h.action = 'DIFFERENTIAL' AND h.status = 'COMPLETED' AND NOT h.was_full_fallback \
         FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
         WHERE s.pgt_name = 'grouped_mapped' ORDER BY h.refresh_id DESC LIMIT 1",
    ).await;
    assert!(
        latest_is_differential,
        "repair must preserve later differential maintenance"
    );
}
