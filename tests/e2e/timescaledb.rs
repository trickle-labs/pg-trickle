//! Reusable assertions and fixtures for real TimescaleDB E2E qualification.

#![allow(dead_code)]

use super::E2eDb;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CdcMode {
    Row,
    Statement,
}

#[derive(Debug)]
pub struct RefreshEvidence {
    pub stream_status: String,
    pub requested_mode: String,
    pub effective_mode: Option<String>,
    pub action: String,
    pub status: String,
    pub strategy: Option<String>,
    pub reason: Option<String>,
    pub full_fallback: bool,
    pub needs_reinit: bool,
    pub consumer_frontier: Option<String>,
}

pub type ChangeBufferLogicalIdentity = (
    Option<String>,
    String,
    String,
    String,
    serde_json::Value,
    String,
    serde_json::Value,
);
pub type ExactChangeBufferIdentity = (i64, ChangeBufferLogicalIdentity);

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, sqlx::FromRow)]
pub struct ChangeBufferEvent {
    pub change_id: i64,
    pub lsn: String,
    pub action: String,
    pub source_xid: Option<String>,
    pub row_identity: String,
    pub changed_cols: serde_json::Value,
    pub capture_relid: String,
    pub captured_image: serde_json::Value,
}

impl ChangeBufferEvent {
    pub fn logical_identity(&self) -> ChangeBufferLogicalIdentity {
        (
            self.source_xid.clone(),
            self.lsn.clone(),
            self.action.clone(),
            self.row_identity.clone(),
            self.changed_cols.clone(),
            self.capture_relid.clone(),
            self.captured_image.clone(),
        )
    }

    pub fn exact_buffer_identity(&self) -> ExactChangeBufferIdentity {
        (self.change_id, self.logical_identity())
    }
}

pub fn is_incremental_strategy(strategy: Option<&str>, effective_mode: Option<&str>) -> bool {
    match strategy {
        Some("APPEND_ONLY") => effective_mode == Some("APPEND_ONLY"),
        Some(
            "agg_fast_path"
            | "intersect_private_state"
            | "merge"
            | "merge_prepared"
            | "reconciliation_delta"
            | "hash_merge"
            | "delete_insert"
            | "explicit_dml"
            | "explicit_dml_exact_join"
            | "explicit_dml_reconciled"
            | "pipeline"
            | "vector_agg"
            | "centroid_algebraic"
            | "centroid_rebase_group_rescan",
        ) => effective_mode == Some("DIFFERENTIAL"),
        _ => false,
    }
}

pub async fn setup(db: &E2eDb) -> String {
    db.execute("CREATE EXTENSION IF NOT EXISTS timescaledb CASCADE")
        .await;
    let version: String = db
        .query_scalar("SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'")
        .await;
    if let Ok(expected) = std::env::var("TIMESCALEDB_EXPECTED_VERSION")
        && !expected.is_empty()
    {
        assert_eq!(
            version, expected,
            "unexpected installed TimescaleDB version"
        );
    }
    version
}

pub async fn create_hypertable(
    db: &E2eDb,
    table_sql: &str,
    relation: &str,
    time_column: &str,
    chunk_interval: &str,
) {
    db.execute(table_sql).await;
    db.execute(&format!(
        "SELECT create_hypertable('{relation}'::regclass, by_range('{time_column}', interval '{chunk_interval}'))"
    ))
    .await;
}

pub async fn assert_matches_query(db: &E2eDb, st_table: &str, defining_query: &str) {
    super::oracle::assert_st_query_exact(db, st_table, defining_query, "TimescaleDB compatibility")
        .await;
}

pub async fn assert_cdc_mode(db: &E2eDb, relation: &str, mode: CdcMode) {
    let oid = db.table_oid(relation).await as i64;
    let dependencies: Vec<(String, String)> = sqlx::query_as(
        "SELECT st.pgt_name::text, d.cdc_mode
         FROM pgtrickle.pgt_dependencies d
         JOIN pgtrickle.pgt_stream_tables st USING (pgt_id)
         WHERE d.source_relid = $1::oid AND d.source_type = 'TABLE'
         ORDER BY st.pgt_name",
    )
    .bind(oid)
    .fetch_all(&db.pool)
    .await
    .unwrap_or_else(|error| panic!("failed to inspect CDC dependencies for {relation}: {error}"));
    assert!(
        !dependencies.is_empty()
            && dependencies
                .iter()
                .all(|(_, cdc_mode)| cdc_mode == "TRIGGER"),
        "expected every consumer of {relation} to use trigger CDC; observed {dependencies:?}"
    );
    let stable: String = db
        .query_scalar(&format!(
            "SELECT source_stable_name FROM pgtrickle.pgt_change_tracking WHERE source_relid = {oid}::oid"
        ))
        .await;
    let row_trigger_name = format!("pg_trickle_cdc_{stable}");
    let inventory: Vec<(String, String, bool, bool)> = sqlx::query_as(
        "WITH RECURSIVE rels(oid, relname) AS (
             SELECT c.oid, c.relname::text FROM pg_class c WHERE c.oid = $1::oid
             UNION ALL
             SELECT child.oid, child.relname::text
             FROM pg_inherits i JOIN rels parent ON parent.oid = i.inhparent
             JOIN pg_class child ON child.oid = i.inhrelid
         )
         SELECT rels.relname, COALESCE(t.tgname::text, ''),
                COALESCE((t.tgtype & 1) = 1, false), rels.oid = $1::oid
         FROM rels LEFT JOIN pg_trigger t ON t.tgrelid = rels.oid AND NOT t.tgisinternal
         ORDER BY rels.relname, t.tgname",
    )
    .bind(oid)
    .fetch_all(&db.pool)
    .await
    .unwrap_or_else(|error| panic!("failed to inspect CDC triggers for {relation}: {error}"));
    let relations: std::collections::BTreeSet<_> =
        inventory.iter().map(|(rel, _, _, _)| rel.clone()).collect();
    let mut failures = Vec::new();
    for rel in &relations {
        let is_root = inventory
            .iter()
            .find(|(name, _, _, _)| name == rel)
            .is_some_and(|(_, _, _, root)| *root);
        let mut expected_names = std::collections::BTreeSet::new();
        match mode {
            CdcMode::Row => {
                expected_names.insert(row_trigger_name.clone());
            }
            CdcMode::Statement => {
                expected_names.extend(
                    ["ins", "upd", "del"]
                        .into_iter()
                        .map(|suffix| format!("pg_trickle_cdc_{suffix}_{stable}")),
                );
            }
        }
        if is_root {
            expected_names.insert(format!("pg_trickle_cdc_truncate_{stable}"));
        }
        let triggers: Vec<(String, bool)> = inventory
            .iter()
            .filter(|(name, _, _, _)| name == rel)
            .filter(|(_, name, _, _)| !name.is_empty())
            .map(|(_, name, row, _)| (name.clone(), *row))
            .collect();
        let observed_names: std::collections::BTreeSet<_> = triggers
            .iter()
            .filter(|(name, _)| name.starts_with("pg_trickle_cdc_"))
            .map(|(name, _)| name.clone())
            .collect();
        if observed_names != expected_names {
            failures.push(format!(
                "{rel}: expected pg_trickle CDC trigger inventory {expected_names:?}, observed {observed_names:?}"
            ));
        }
        for (name, row) in &triggers {
            let expected_row_level = mode == CdcMode::Row && name == &row_trigger_name;
            if expected_names.contains(name) && *row != expected_row_level {
                failures.push(format!(
                    "{rel}: trigger {name} has the wrong row/statement level; observed {triggers:?}"
                ));
            }
        }
    }
    assert!(
        failures.is_empty(),
        "CDC trigger inventory mismatch for {relation}: {failures:?}"
    );
}

pub async fn pending_buffer_rows(db: &E2eDb, source_relation: &str) -> i64 {
    let source_oid = db.table_oid(source_relation).await as i64;
    let buffer = db.change_buffer_table(source_oid).await;
    db.query_scalar(&format!("SELECT count(*) FROM {buffer}"))
        .await
}

/// Read logical source CDC events, optionally restricted to one consumer's
/// unconsumed `lsn > frontier` window. `change_id` is retained as physical
/// ordering evidence; ownership assertions compare `logical_identity()`.
pub async fn change_buffer_events(
    db: &E2eDb,
    source_oid: i64,
    after_lsn: Option<&str>,
    through_lsn: Option<&str>,
) -> Vec<ChangeBufferEvent> {
    let buffer = db.change_buffer_table(source_oid).await;
    sqlx::query_as::<_, ChangeBufferEvent>(sqlx::AssertSqlSafe(format!(
        "SELECT change_id, lsn::text AS lsn, pg_catalog.btrim(action::text) AS action, \
                source_xid::text AS source_xid, \
                pg_catalog.encode(__pgt_row_id, 'hex') AS row_identity, \
                COALESCE(to_jsonb(changed_cols), 'null'::jsonb) AS changed_cols, \
                capture_relid::text AS capture_relid, \
                pg_catalog.to_jsonb(c) - ARRAY[\
                    'change_id','lsn','action','source_xid','source_commit_at',\
                    '__pgt_row_id','changed_cols','capture_relid','__pgt_trace_context'\
                ] AS captured_image \
           FROM {buffer} c \
          WHERE action IN ('I','D','T') \
            AND ($1::text IS NULL OR lsn > $1::pg_lsn) \
            AND ($2::text IS NULL OR lsn <= $2::pg_lsn) \
          ORDER BY lsn, change_id"
    )))
    .bind(after_lsn)
    .bind(through_lsn)
    .fetch_all(&db.pool)
    .await
    .unwrap_or_else(|error| {
        panic!("failed to read logical CDC events for source {source_oid}: {error}")
    })
}

/// Read the installed crash-recovery sentinel independently of ordinary CDC.
pub async fn change_buffer_sentinel(db: &E2eDb, source_oid: i64) -> Vec<(i64, String, String)> {
    let buffer = db.change_buffer_table(source_oid).await;
    sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT change_id, lsn::text, pg_catalog.encode(__pgt_row_id, 'hex') \
           FROM {buffer} WHERE action = 'S' ORDER BY change_id"
    )))
    .fetch_all(&db.pool)
    .await
    .unwrap_or_else(|error| panic!("failed to read CDC sentinel for source {source_oid}: {error}"))
}

pub async fn consumer_source_frontier(db: &E2eDb, pgt_id: i64, source_oid: i64) -> Option<String> {
    sqlx::query_scalar(
        "SELECT frontier->'sources'->($2::text)->>'lsn' \
           FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1",
    )
    .bind(pgt_id)
    .bind(source_oid.to_string())
    .fetch_optional(&db.pool)
    .await
    .unwrap_or_else(|error| panic!("failed to read source frontier for consumer {pgt_id}: {error}"))
    .flatten()
}

pub async fn refresh_evidence(db: &E2eDb, st_name: &str) -> RefreshEvidence {
    sqlx::query_as::<_, (String, String, Option<String>, String, String, Option<String>, Option<String>, bool, bool, Option<String>)>(
        "SELECT st.status, st.requested_refresh_mode, st.effective_refresh_mode, h.action, h.status,
                h.merge_strategy_used, h.refresh_reason, h.was_full_fallback,
                st.needs_reinit, st.frontier::text
         FROM pgtrickle.pgt_stream_tables st
         JOIN LATERAL (
             SELECT * FROM pgtrickle.pgt_refresh_history h
             WHERE h.pgt_id = st.pgt_id ORDER BY h.refresh_id DESC LIMIT 1
         ) h ON true
         WHERE st.pgt_schema || '.' || st.pgt_name = $1 OR st.pgt_name = $1",
    )
    .bind(st_name)
    .fetch_one(&db.pool)
    .await
    .map(|(stream_status, requested_mode, effective_mode, action, status, strategy, reason, full_fallback, needs_reinit, consumer_frontier)| {
        RefreshEvidence {
            stream_status,
            requested_mode, effective_mode, action, status, strategy, reason,
            full_fallback, needs_reinit, consumer_frontier,
        }
    })
    .unwrap_or_else(|error| panic!("failed to inspect refresh evidence for {st_name}: {error}"))
}

pub async fn source_frontier(db: &E2eDb, source_relation: &str) -> Option<String> {
    let oid = db.table_oid(source_relation).await as i64;
    let buffer = db.change_buffer_table(oid).await;
    db.query_scalar_opt(&format!(
        "SELECT max(lsn)::text FROM {buffer} WHERE action IN ('I', 'D')"
    ))
    .await
}

pub async fn assert_differential_refresh(
    db: &E2eDb,
    st_name: &str,
    requested_mode: &str,
) -> RefreshEvidence {
    assert_refresh(
        db,
        st_name,
        requested_mode,
        "DIFFERENTIAL",
        "DIFFERENTIAL",
        None,
    )
    .await
}

pub async fn assert_refresh(
    db: &E2eDb,
    st_name: &str,
    requested_mode: &str,
    effective_mode: &str,
    expected_action: &str,
    reason_contains: Option<&str>,
) -> RefreshEvidence {
    let evidence = refresh_evidence(db, st_name).await;
    assert_eq!(
        evidence.stream_status, "ACTIVE",
        "unexpected suspension or error for {st_name}: {evidence:?}"
    );
    assert_eq!(
        evidence.requested_mode, requested_mode,
        "requested refresh mode changed for {st_name}"
    );
    assert!(
        evidence.effective_mode.as_deref() == Some(effective_mode)
            || (effective_mode == "DIFFERENTIAL"
                && evidence.effective_mode.as_deref() == Some("APPEND_ONLY")),
        "effective refresh mode changed for {st_name}: {evidence:?}"
    );
    assert_eq!(
        (evidence.action.as_str(), evidence.status.as_str()),
        (expected_action, "COMPLETED"),
        "refresh action/status mismatch for {st_name}: {evidence:?}"
    );
    if expected_action == "DIFFERENTIAL" {
        assert!(
            is_incremental_strategy(
                evidence.strategy.as_deref(),
                evidence.effective_mode.as_deref()
            ),
            "missing or unexpected FULL differential strategy for {st_name}: {evidence:?}"
        );
    }
    assert!(
        !evidence.full_fallback,
        "unexpected FULL fallback for {st_name}: {evidence:?}"
    );
    assert!(
        !evidence.needs_reinit,
        "unexpected needs_reinit for {st_name}: {evidence:?}"
    );
    if let Some(expected) = reason_contains {
        assert!(
            evidence
                .reason
                .as_deref()
                .is_some_and(|reason| reason.contains(expected)),
            "refresh reason for {st_name} did not contain {expected:?}: {evidence:?}"
        );
    }
    evidence
}

pub async fn assert_frontiers_advanced(
    db: &E2eDb,
    source_relation: &str,
    st_name: &str,
    prior_source_frontier: Option<&str>,
    prior_consumer_frontier: Option<&str>,
) -> (Option<String>, Option<String>) {
    let current_source_frontier = source_frontier(db, source_relation).await;
    let current_consumer_frontier = refresh_evidence(db, st_name).await.consumer_frontier;
    assert_ne!(
        prior_source_frontier,
        current_source_frontier.as_deref(),
        "source frontier did not advance for {source_relation}"
    );
    assert_ne!(
        prior_consumer_frontier,
        current_consumer_frontier.as_deref(),
        "consumer frontier did not advance for {st_name}"
    );
    (current_source_frontier, current_consumer_frontier)
}

pub async fn assert_no_unnecessary_reinitialization(
    db: &E2eDb,
    st_name: &str,
    prior_reinitialize_count: i64,
) {
    let current_reinitialize_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pgtrickle.pgt_refresh_history h
         JOIN pgtrickle.pgt_stream_tables st USING (pgt_id)
         WHERE (st.pgt_schema || '.' || st.pgt_name = $1 OR st.pgt_name = $1)
           AND h.action = 'REINITIALIZE' AND h.status = 'COMPLETED'",
    )
    .bind(st_name)
    .fetch_one(&db.pool)
    .await
    .unwrap_or_else(|error| panic!("failed to count reinitializations for {st_name}: {error}"));
    let evidence = refresh_evidence(db, st_name).await;
    assert_eq!(
        current_reinitialize_count, prior_reinitialize_count,
        "unexpected REINITIALIZE for {st_name}"
    );
    assert!(
        !evidence.needs_reinit,
        "{st_name} still needs reinitialization: {evidence:?}"
    );
}
