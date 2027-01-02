//! E2E smoke tests — verify the test harness and extension load correctly.
//!
//! These are the most basic E2E tests: start a container with the compiled
//! extension, run CREATE EXTENSION, and verify core functionality works.
//!
//! Prerequisites: `./tests/build_e2e_image.sh`

mod e2e;

use e2e::E2eDb;

// ── Container & Extension Loading ──────────────────────────────────────────

#[test]
fn test_container_start_error_preserves_first_failure() {
    for detail in [
        "Docker HTTP 500: failed to bind host port 0.0.0.0:59227/tcp: address already in use",
        "Bind for 0.0.0.0:59247 failed: port is already allocated",
        "Ports are not available: exposing port TCP 0.0.0.0:59274",
    ] {
        let message = e2e::container_start_error("shared", detail);
        assert!(message.contains("could not publish the host port"));
        assert!(!message.contains("image"));
        assert!(message.ends_with(detail));
    }

    let missing = "Docker HTTP 404: No such image: pg_trickle_e2e:task";
    let message = e2e::container_start_error("dedicated", missing);
    assert!(message.contains("Docker image missing"));
    assert!(message.ends_with(missing));

    let other = "Docker HTTP 500: mount denied";
    let message = e2e::container_start_error("bench", other);
    assert_eq!(
        message,
        format!("bench: Container startup failed.\n{other}")
    );
}

#[tokio::test]
async fn test_container_starts_with_extension_image() {
    let db = E2eDb::new().await;

    // Verify PostgreSQL 18.7 is running
    let version: String = db.query_scalar("SELECT version()").await;
    assert!(
        version.contains("PostgreSQL 18"),
        "Expected PostgreSQL 18, got: {}",
        version
    );
}

#[test]
fn test_image_reference_preserves_registry_port() {
    let remote = "registry.example:5000/pg-trickle/e2e";
    for (reference, name, tag) in [
        ("pg_trickle_e2e", "pg_trickle_e2e", "latest"),
        ("pg_trickle_e2e:task", "pg_trickle_e2e", "task"),
        (remote, remote, "latest"),
        ("registry.example:5000/pg-trickle/e2e:task", remote, "task"),
    ] {
        let (actual_name, actual_tag) = e2e::image::parse(reference);
        assert_eq!(actual_name, name, "{reference}");
        assert_eq!(actual_tag, tag, "{reference}");
    }
}

#[tokio::test]
async fn test_create_extension_succeeds() {
    let db = E2eDb::new().await.with_extension().await;

    // Verify the extension is installed
    let exists: bool = db
        .query_scalar("SELECT EXISTS(SELECT 1 FROM pg_extension WHERE extname = 'pg_trickle')")
        .await;
    assert!(exists, "Extension should be installed");
}

#[tokio::test]
async fn test_pg_trickle_schema_created() {
    let db = E2eDb::new().await.with_extension().await;

    let pg_trickle_exists: bool = db
        .query_scalar(
            "SELECT EXISTS(SELECT 1 FROM information_schema.schemata WHERE schema_name = 'pgtrickle')",
        )
        .await;
    assert!(pg_trickle_exists, "pg_trickle schema should exist");

    let changes_exists: bool = db
        .query_scalar(
            "SELECT EXISTS(SELECT 1 FROM information_schema.schemata WHERE schema_name = 'pgtrickle_changes')",
        )
        .await;
    assert!(changes_exists, "pgtrickle_changes schema should exist");
}

#[tokio::test]
async fn test_catalog_tables_created() {
    let db = E2eDb::new().await.with_extension().await;

    let tables = [
        ("pgtrickle", "pgt_stream_tables"),
        ("pgtrickle", "pgt_dependencies"),
        ("pgtrickle", "pgt_refresh_history"),
        ("pgtrickle", "pgt_change_tracking"),
    ];

    for (schema, table) in tables {
        let exists = db.table_exists(schema, table).await;
        assert!(exists, "Table {}.{} should exist", schema, table);
    }
}

#[tokio::test]
async fn test_pgt_status_returns_empty_initially() {
    let db = E2eDb::new().await.with_extension().await;

    // pgt_status() should return 0 rows when no STs exist
    let count: i64 = db
        .query_scalar("SELECT count(*) FROM pgtrickle.pgt_status()")
        .await;
    assert_eq!(count, 0);
}

#[tokio::test]
async fn test_create_and_query_stream_table() {
    let db = E2eDb::new().await.with_extension().await;

    // Set up source data
    db.execute("CREATE TABLE orders (id INT PRIMARY KEY, customer_id INT, amount NUMERIC)")
        .await;
    db.execute(
        "INSERT INTO orders VALUES (1, 1, 100), (2, 1, 200), (3, 2, 50), (4, 2, 150), (5, 3, 300)",
    )
    .await;

    // Create a stream table with aggregation
    db.create_st(
        "order_totals",
        "SELECT customer_id, sum(amount) as total_amount FROM orders GROUP BY customer_id",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    // Verify catalog entry
    let (status, mode, populated, errors) = db.pgt_status("order_totals").await;
    assert_eq!(status, "ACTIVE");
    assert_eq!(mode, "DIFFERENTIAL");
    assert!(populated);
    assert_eq!(errors, 0);

    // Verify materialized data
    let row_count = db.count("public.order_totals").await;
    assert_eq!(row_count, 3, "Should have 3 customer groups");

    // Verify aggregate values — use explicit cast to avoid type ambiguity
    let total_1: i64 = db
        .query_scalar("SELECT total_amount::bigint FROM public.order_totals WHERE customer_id = 1")
        .await;
    assert_eq!(total_1, 300); // 100 + 200

    let total_2: i64 = db
        .query_scalar("SELECT total_amount::bigint FROM public.order_totals WHERE customer_id = 2")
        .await;
    assert_eq!(total_2, 200); // 50 + 150

    let total_3: i64 = db
        .query_scalar("SELECT total_amount::bigint FROM public.order_totals WHERE customer_id = 3")
        .await;
    assert_eq!(total_3, 300);
}

#[tokio::test]
async fn test_refresh_picks_up_new_data() {
    let db = E2eDb::new().await.with_extension().await;

    // Create source and ST
    db.execute("CREATE TABLE items (id INT PRIMARY KEY, qty INT)")
        .await;
    db.execute("INSERT INTO items VALUES (1, 10), (2, 20)")
        .await;

    db.create_st(
        "item_mirror",
        "SELECT id, qty FROM items",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    let initial_count = db.count("public.item_mirror").await;
    assert_eq!(initial_count, 2);

    // Insert new data into source
    db.execute("INSERT INTO items VALUES (3, 30), (4, 40)")
        .await;

    // Refresh the ST
    db.refresh_st("item_mirror").await;

    let refreshed_count = db.count("public.item_mirror").await;
    assert_eq!(refreshed_count, 4);
}

#[tokio::test]
async fn test_drop_cleans_up() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE src (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute("INSERT INTO src VALUES (1, 'hello')").await;

    db.create_st("temp_st", "SELECT id, val FROM src", "1m", "FULL")
        .await;

    // Verify it exists
    let exists = db.table_exists("public", "temp_st").await;
    assert!(exists, "ST storage table should exist before drop");

    // Drop it
    db.drop_st("temp_st").await;

    // Verify cleanup
    let exists = db.table_exists("public", "temp_st").await;
    assert!(!exists, "ST storage table should be gone after drop");

    let catalog_count: i64 = db
        .query_scalar("SELECT count(*) FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'temp_st'")
        .await;
    assert_eq!(catalog_count, 0, "Catalog entry should be removed");
}

#[tokio::test]
async fn test_monitoring_views_exist() {
    let db = E2eDb::new().await.with_extension().await;

    // Both monitoring views should be queryable
    let info_count: i64 = db
        .query_scalar("SELECT count(*) FROM pgtrickle.stream_tables_info")
        .await;
    assert_eq!(info_count, 0);

    let stat_count: i64 = db
        .query_scalar("SELECT count(*) FROM pgtrickle.pg_stat_stream_tables")
        .await;
    assert_eq!(stat_count, 0);
}

#[tokio::test]
async fn test_event_triggers_installed() {
    let db = E2eDb::new().await.with_extension().await;

    let ddl_trigger: bool = db
        .query_scalar(
            "SELECT EXISTS(SELECT 1 FROM pg_event_trigger WHERE evtname = 'pg_trickle_ddl_tracker')",
        )
        .await;
    assert!(ddl_trigger, "DDL event trigger should exist");

    let drop_trigger: bool = db
        .query_scalar(
            "SELECT EXISTS(SELECT 1 FROM pg_event_trigger WHERE evtname = 'pg_trickle_drop_tracker')",
        )
        .await;
    assert!(drop_trigger, "Drop event trigger should exist");
}

#[tokio::test]
async fn test_v104_capabilities_are_stable() {
    let db = E2eDb::new().await.with_extension().await;

    let capability_count: i64 = db
        .query_scalar("SELECT count(*) FROM pgtrickle.integration_capabilities()")
        .await;
    assert_eq!(capability_count, 2);

    let graph_enabled: bool = db
        .query_scalar(
            "SELECT enabled FROM pgtrickle.integration_capabilities() \
             WHERE capability = 'external_graph_refresh'",
        )
        .await;
    let graph_status: String = db
        .query_scalar(
            "SELECT details->>'status' FROM pgtrickle.integration_capabilities() \
             WHERE capability = 'external_graph_refresh'",
        )
        .await;
    let delta_enabled: bool = db
        .query_scalar(
            "SELECT enabled FROM pgtrickle.integration_capabilities() \
             WHERE capability = 'output_delta_consumer'",
        )
        .await;
    let delta_status: String = db
        .query_scalar(
            "SELECT details->>'status' FROM pgtrickle.integration_capabilities() \
             WHERE capability = 'output_delta_consumer'",
        )
        .await;
    assert!(graph_enabled);
    assert_eq!(graph_status, "stable");
    assert!(delta_enabled);
    assert_eq!(delta_status, "stable");
}

#[tokio::test]
async fn test_v104_external_graph_can_change_orchestration_mode() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE v093_source (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute(
        "SELECT pgtrickle.create_stream_table(\
             name => 'v093_external',\
             query => 'SELECT id, val FROM v093_source',\
             schedule => '1m',\
             refresh_mode => 'FULL',\
             initialize => false,\
             orchestration_mode => 'EXTERNAL'\
         )",
    )
    .await;

    let mode: String = db
        .query_scalar(
            "SELECT orchestration_mode FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_name = 'v093_external'",
        )
        .await;
    assert_eq!(mode, "EXTERNAL");

    let refresh = db
        .try_execute("SELECT pgtrickle.refresh_stream_table('v093_external')")
        .await;
    assert!(
        refresh.is_err(),
        "managed refresh must reject EXTERNAL tables"
    );

    let mode_change = db
        .try_execute(
            "SELECT pgtrickle.set_orchestration_mode(\
             'public.v093_external'::regclass, 'MANAGED'\
         )",
        )
        .await;
    assert!(mode_change.is_ok());

    let mode: String = db
        .query_scalar(
            "SELECT orchestration_mode FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_name = 'v093_external'",
        )
        .await;
    assert_eq!(mode, "MANAGED");
}

#[tokio::test]
async fn test_v104_graph_contract_rejects_duplicate_roots() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE v093_graph_source (id INT PRIMARY KEY, val TEXT)")
        .await;
    for name in ["v093_graph_a", "v093_graph_b"] {
        let query = if name.ends_with('a') {
            "SELECT id, val FROM v093_graph_source"
        } else {
            "SELECT id, val FROM public.v093_graph_a"
        };
        db.execute(&format!(
            "SELECT pgtrickle.create_stream_table(\
                 name => '{name}', query => '{query}', schedule => '1m',\
                 refresh_mode => 'FULL', initialize => false,\
                 orchestration_mode => 'EXTERNAL'\
             )"
        ))
        .await;
    }

    let contract = db
        .try_execute(
            "SELECT * FROM pgtrickle.stream_table_contract(\
                'public.v093_graph_a'::regclass)",
        )
        .await;
    assert!(contract.is_ok());

    let duplicate_roots = db
        .try_execute(
            "SELECT * FROM pgtrickle.graph_contract(ARRAY[\
                 'public.v093_graph_b'::regclass, 'public.v093_graph_b'::regclass\
             ])",
        )
        .await;
    assert!(
        duplicate_roots.is_err(),
        "duplicate graph roots must reject"
    );
}

#[test]
fn test_shared_sql_guard_rejects_cluster_global_alter_system() {
    assert!(e2e::is_cluster_global_sql(
        "ALTER SYSTEM SET pg_trickle.enabled = false"
    ));
    assert!(e2e::is_cluster_global_sql("  alter\n  system reset all"));
    assert!(e2e::is_cluster_global_sql(
        "SELECT 1; ALTER SYSTEM SET work_mem = '16MB'"
    ));
    assert!(!e2e::is_cluster_global_sql(
        "ALTER DATABASE current_db SET pg_trickle.enabled = off"
    ));
    assert!(!e2e::is_cluster_global_sql(
        "SELECT pgtrickle.refresh_stream_table('st_a')"
    ));
}

#[tokio::test]
async fn test_graph_shared_source_keeps_sibling_contracts_and_one_boundary() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE graph_src (id int PRIMARY KEY, a int, b int)")
        .await;
    for col in ["a", "b"] {
        db.execute(&format!(
            "SELECT pgtrickle.create_stream_table(
                name => 'graph_{col}', query => 'SELECT id, {col} FROM public.graph_src',
                schedule => '1m', refresh_mode => 'DIFFERENTIAL',
                orchestration_mode => 'EXTERNAL')"
        ))
        .await;
    }
    let roots = "ARRAY['public.graph_a'::regclass, 'public.graph_b'::regclass]";
    let reverse = "ARRAY['public.graph_b'::regclass, 'public.graph_a'::regclass]";
    let stable: bool = db
        .query_scalar(&format!(
            "SELECT x.graph_digest = y.graph_digest AND x.contract = y.contract
             FROM pgtrickle.graph_contract({roots}) x, pgtrickle.graph_contract({reverse}) y"
        ))
        .await;
    assert!(stable);
    db.execute("INSERT INTO graph_src VALUES (1, 11, 22)").await;
    for _ in 0..2 {
        let proven: bool = db
            .query_scalar(&format!(
                "SELECT jsonb_array_length(r.source_boundary->'sources') = 1
                    AND r.source_boundary #>> '{{sources,0,completeness}}' = 'PROVEN'
                 FROM pgtrickle.graph_contract({roots}) c
                 CROSS JOIN LATERAL pgtrickle.refresh_graph_strict({roots}, c.graph_digest) r"
            ))
            .await;
        assert!(proven);
        db.assert_st_matches_query("graph_a", "SELECT id, a FROM graph_src")
            .await;
        db.assert_st_matches_query("graph_b", "SELECT id, b FROM graph_src")
            .await;
    }
}
