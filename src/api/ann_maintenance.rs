//! Durable, explicit ANN maintenance intents.

use pgrx::prelude::*;

use crate::error::PgTrickleError;

/// Record one explicit ANN maintenance intent without executing a rebuild.
#[pg_extern(schema = "pgtrickle", security_definer)]
#[search_path(pgtrickle, pg_catalog, pg_temp)]
pub fn request_ann_maintenance(stream_table: pg_sys::Oid, index_oid: pg_sys::Oid) -> i64 {
    request_ann_maintenance_impl(stream_table, index_oid, true)
        .and_then(|request| request.ok_or_else(|| invalid_index(stream_table, index_oid)))
        .unwrap_or_else(|error| pgrx::error!("request_ann_maintenance: {error}"))
}

fn invalid_index(stream_table: pg_sys::Oid, index: pg_sys::Oid) -> PgTrickleError {
    PgTrickleError::InvalidArgument(format!(
        "index {index} is not a valid, authorized ANN leaf of stream table {stream_table}, or its recorded identity changed"
    ))
}

fn request_ann_maintenance_impl(
    stream_table: pg_sys::Oid,
    index: pg_sys::Oid,
    allow_pending: bool,
) -> Result<Option<i64>, PgTrickleError> {
    let caller = super::helpers::outer_user_id();
    let request = Spi::connect_mut(|client| {
        let rows = client.update(
            "WITH RECURSIVE root AS (\
               SELECT s.pgt_id, s.pgt_relid, s.ann_refresh_epoch, c.relnamespace \
               FROM pgtrickle.pgt_stream_tables s \
               JOIN pg_catalog.pg_class c ON c.oid = s.pgt_relid \
               WHERE s.pgt_relid = $1\
             ), storage(relid) AS (\
               SELECT pgt_relid FROM root \
               UNION ALL SELECT i.inhrelid FROM pg_catalog.pg_inherits i \
                 JOIN storage parent ON parent.relid = i.inhparent\
             ) \
             INSERT INTO pgtrickle.pgt_ann_maintenance_requests \
               (pgt_id, database_oid, system_identifier, root_relid, leaf_relid, \
                index_relid, index_filenode, index_definition, first_observed_epoch, last_observed_epoch) \
             SELECT root.pgt_id, (SELECT oid FROM pg_catalog.pg_database WHERE datname = pg_catalog.current_database()), \
               (SELECT system_identifier::text FROM pg_catalog.pg_control_system()), \
               root.pgt_relid, leaf.oid, idx.oid, pg_catalog.pg_relation_filenode(idx.oid), \
               pg_catalog.pg_get_indexdef(idx.oid), root.ann_refresh_epoch, root.ann_refresh_epoch \
             FROM root CROSS JOIN storage s \
             JOIN pg_catalog.pg_class leaf ON leaf.oid = s.relid \
             JOIN pg_catalog.pg_index i ON i.indrelid = leaf.oid \
             JOIN pg_catalog.pg_class idx ON idx.oid = i.indexrelid \
             JOIN pg_catalog.pg_am am ON am.oid = idx.relam \
             WHERE idx.oid = $2 AND idx.relkind = 'i' AND am.amname IN ('hnsw', 'ivfflat') \
               AND i.indisvalid AND i.indisready AND i.indislive \
               AND pg_catalog.pg_relation_filenode(idx.oid) IS NOT NULL \
               AND pg_catalog.has_schema_privilege($3, root.relnamespace, 'USAGE') \
               AND pg_catalog.has_table_privilege($3, root.pgt_relid, 'SELECT') \
               AND pg_catalog.has_schema_privilege($3, leaf.relnamespace, 'USAGE') \
               AND pg_catalog.has_table_privilege($3, leaf.oid, 'MAINTAIN') \
             ON CONFLICT (pgt_id, index_relid, index_filenode) DO UPDATE \
               SET last_requested_at = pg_catalog.clock_timestamp(), \
                   pending_during_run = pgtrickle.pgt_ann_maintenance_requests.pending_during_run \
                     OR pgtrickle.pgt_ann_maintenance_requests.state = 'RUNNING', \
                   cancel_requested = CASE WHEN pgtrickle.pgt_ann_maintenance_requests.state = 'RUNNING' \
                     THEN pgtrickle.pgt_ann_maintenance_requests.cancel_requested ELSE false END, \
                   state = CASE WHEN pgtrickle.pgt_ann_maintenance_requests.state = 'RUNNING' \
                     THEN 'RUNNING' ELSE 'REQUESTED' END, \
                   first_observed_epoch = CASE \
                     WHEN pgtrickle.pgt_ann_maintenance_requests.first_observed_epoch IS NULL \
                       OR EXCLUDED.first_observed_epoch IS NULL THEN NULL \
                     ELSE LEAST(pgtrickle.pgt_ann_maintenance_requests.first_observed_epoch, EXCLUDED.first_observed_epoch) END, \
                   last_observed_epoch = CASE \
                     WHEN pgtrickle.pgt_ann_maintenance_requests.last_observed_epoch IS NULL \
                       OR EXCLUDED.last_observed_epoch IS NULL THEN NULL \
                     ELSE GREATEST(pgtrickle.pgt_ann_maintenance_requests.last_observed_epoch, EXCLUDED.last_observed_epoch) END \
             WHERE pgtrickle.pgt_ann_maintenance_requests.database_oid = EXCLUDED.database_oid \
               AND pgtrickle.pgt_ann_maintenance_requests.system_identifier = EXCLUDED.system_identifier \
               AND pgtrickle.pgt_ann_maintenance_requests.root_relid = EXCLUDED.root_relid \
               AND pgtrickle.pgt_ann_maintenance_requests.leaf_relid = EXCLUDED.leaf_relid \
               AND pgtrickle.pgt_ann_maintenance_requests.index_definition = EXCLUDED.index_definition \
               AND ($4 OR pgtrickle.pgt_ann_maintenance_requests.state NOT IN ('REQUESTED', 'RUNNING')) \
             RETURNING request_id",
            Some(1),
            &[stream_table.into(), index.into(), caller.into(), allow_pending.into()],
        )?;
        if rows.is_empty() {
            Ok(None)
        } else {
            rows.first().get::<i64>(1)
        }
    })
    .map_err(|error| PgTrickleError::SpiError(error.to_string()))?;
    Ok(request)
}

/// Request a rebuild only when a watermark-bound estimate crosses the threshold.
#[pg_extern(schema = "pgtrickle", security_definer)]
#[search_path(pgtrickle, pg_catalog, pg_temp)]
pub fn request_ann_maintenance_if_needed(
    stream_table: pg_sys::Oid,
    index_oid: pg_sys::Oid,
    estimated_rows: i64,
    estimate_generation: i64,
    estimate_operations: i64,
) -> pgrx::JsonB {
    request_ann_maintenance_if_needed_impl(
        stream_table,
        index_oid,
        estimated_rows,
        estimate_generation,
        estimate_operations,
    )
    .unwrap_or_else(|error| pgrx::error!("request_ann_maintenance_if_needed: {error}"))
}

fn request_ann_maintenance_if_needed_impl(
    stream_table: pg_sys::Oid,
    index: pg_sys::Oid,
    estimated_rows: i64,
    estimate_generation: i64,
    estimate_operations: i64,
) -> Result<pgrx::JsonB, PgTrickleError> {
    if estimated_rows <= 0 || estimate_generation < 0 || estimate_operations < 0 {
        return Err(PgTrickleError::InvalidArgument(
            "provide a positive row estimate and nonnegative estimate watermark".into(),
        ));
    }
    let caller = super::helpers::outer_user_id();
    let threshold = crate::config::pg_trickle_reindex_drift_threshold();
    let decision = Spi::connect_mut(|client| {
        let rows = client.update(
            "WITH RECURSIVE root AS MATERIALIZED (\
               SELECT s.pgt_id, s.pgt_relid, s.st_partition_key, s.ann_churn_generation, \
                 s.ann_churn_operations, COALESCE(s.reindex_drift_threshold, $7::float8) AS threshold, \
                 c.relnamespace, c.relkind AS root_relkind \
               FROM pgtrickle.pgt_stream_tables s \
               JOIN pg_catalog.pg_class c ON c.oid = s.pgt_relid \
               WHERE s.pgt_relid = $1 FOR UPDATE OF s\
             ), storage(relid) AS (\
               SELECT pgt_relid FROM root \
               UNION ALL SELECT i.inhrelid FROM pg_catalog.pg_inherits i \
                 JOIN storage parent ON parent.relid = i.inhparent\
             ), candidate AS (\
               SELECT root.*, leaf.oid AS leaf_oid, idx.oid AS index_oid, \
                 pg_catalog.pg_relation_filenode(idx.oid) AS filenode, \
                 pg_catalog.pg_get_indexdef(idx.oid) AS definition \
               FROM root CROSS JOIN storage s \
               JOIN pg_catalog.pg_class leaf ON leaf.oid = s.relid \
               JOIN pg_catalog.pg_index i ON i.indrelid = leaf.oid \
               JOIN pg_catalog.pg_class idx ON idx.oid = i.indexrelid \
               JOIN pg_catalog.pg_am am ON am.oid = idx.relam \
               WHERE idx.oid = $2 AND idx.relkind = 'i' AND am.amname IN ('hnsw', 'ivfflat') \
                 AND i.indisvalid AND i.indisready AND i.indislive \
                 AND pg_catalog.pg_relation_filenode(idx.oid) IS NOT NULL \
                 AND pg_catalog.has_schema_privilege($3, root.relnamespace, 'USAGE') \
                 AND pg_catalog.has_table_privilege($3, root.pgt_relid, 'SELECT') \
                 AND pg_catalog.has_schema_privilege($3, leaf.relnamespace, 'USAGE') \
                 AND pg_catalog.has_table_privilege($3, leaf.oid, 'MAINTAIN')\
             ) \
             SELECT pg_catalog.jsonb_build_object(\
               'decision', CASE \
                 WHEN c.st_partition_key IS NOT NULL OR c.root_relkind = 'p' THEN 'partitioned_unknown' \
                 WHEN g.reported_churn_generation IS NULL OR g.reported_churn_operations IS NULL \
                   THEN 'missing_baseline' \
                 WHEN c.ann_churn_generation IS NULL OR c.ann_churn_operations IS NULL \
                   OR c.ann_churn_generation <> g.reported_churn_generation \
                   OR c.ann_churn_operations < g.reported_churn_operations THEN 'unknown_work' \
                 WHEN c.ann_churn_generation <> $4 OR c.ann_churn_operations <> $5 \
                   THEN 'stale_estimate' \
                 WHEN r.state IN ('REQUESTED', 'RUNNING') THEN 'already_requested' \
                 WHEN g.claim_pid IS NOT NULL AND EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity a \
                   WHERE a.pid = g.claim_pid AND a.backend_start = g.claim_backend_start) \
                   THEN 'already_running' \
                 WHEN g.next_eligible_at > pg_catalog.clock_timestamp() THEN 'cooldown' \
                 WHEN (c.ann_churn_operations - g.reported_churn_operations)::numeric \
                   >= $6::numeric * c.threshold::numeric THEN 'threshold_met' \
                 ELSE 'below_threshold' END, \
               'request_id', r.request_id, 'threshold', c.threshold, \
               'estimated_rows', $6::bigint, \
               'known_operations', CASE WHEN c.st_partition_key IS NULL AND c.root_relkind <> 'p' \
                 AND c.ann_churn_generation = g.reported_churn_generation \
                 AND c.ann_churn_operations >= g.reported_churn_operations \
                 THEN c.ann_churn_operations - g.reported_churn_operations END) \
             FROM candidate c \
             LEFT JOIN pgtrickle.pgt_ann_maintenance_claims g ON g.pgt_id = c.pgt_id \
               AND g.leaf_relid = c.leaf_oid \
               AND g.index_key = pg_catalog.sha256(pg_catalog.convert_to(c.definition, 'UTF8')) \
             LEFT JOIN pgtrickle.pgt_ann_maintenance_requests r ON r.pgt_id = c.pgt_id \
               AND r.index_relid = c.index_oid AND r.index_filenode = c.filenode \
               AND r.index_definition = c.definition",
            Some(1),
            &[stream_table.into(), index.into(), caller.into(), estimate_generation.into(),
              estimate_operations.into(), estimated_rows.into(), threshold.into()],
        )?;
        if rows.is_empty() { Ok(None) } else { rows.first().get::<pgrx::JsonB>(1) }
    })
    .map_err(|error: pgrx::spi::SpiError| PgTrickleError::SpiError(error.to_string()))?
    .ok_or_else(|| invalid_index(stream_table, index))?;
    if decision.0["decision"] != "threshold_met" {
        return Ok(decision);
    }
    let mut result = decision.0;
    if let Some(request_id) = request_ann_maintenance_impl(stream_table, index, false)? {
        result["decision"] = "requested".into();
        result["request_id"] = request_id.into();
    } else {
        result["decision"] = "raced".into();
    }
    Ok(pgrx::JsonB(result))
}

/// Inspect a request while rechecking the caller's current privileges.
#[pg_extern(schema = "pgtrickle", security_definer)]
#[search_path(pgtrickle, pg_catalog, pg_temp)]
pub fn ann_maintenance_request(request_id: i64) -> pgrx::JsonB {
    ann_maintenance_request_impl(request_id)
        .unwrap_or_else(|error| pgrx::error!("ann_maintenance_request: {error}"))
}

fn ann_maintenance_request_impl(request_id: i64) -> Result<pgrx::JsonB, PgTrickleError> {
    // REINDEX CONCURRENTLY can drop the old index between the catalog
    // snapshot and pg_get_indexdef's relcache lookup. Isolate the read so
    // that the status remains observable even if that lookup fails.
    let subtxn = crate::scheduler::SubTransaction::begin();
    let result = pgrx::PgTryBuilder::new(std::panic::AssertUnwindSafe(|| {
        Some(ann_maintenance_request_status(request_id, true))
    }))
    .catch_when(pgrx::PgSqlErrorCode::ERRCODE_INTERNAL_ERROR, |error| {
        use pgrx::pg_sys::panic::CaughtError;
        if matches!(
            &error,
            CaughtError::PostgresError(report) | CaughtError::ErrorReport(report)
                if report.message().starts_with("cache lookup failed for relation ")
        ) {
            return None;
        }
        error.rethrow()
    })
    .execute();
    match result {
        Some(Ok(status)) => {
            subtxn.commit();
            Ok(status)
        }
        Some(Err(error)) => {
            subtxn.rollback();
            Err(error)
        }
        None => {
            subtxn.rollback();
            // An unprovable identity must never authorize a claim or DDL.
            // Repeat the authorized status read without deparsing the index.
            ann_maintenance_request_status(request_id, false)
        }
    }
}

fn ann_maintenance_request_status(
    request_id: i64,
    check_index_identity: bool,
) -> Result<pgrx::JsonB, PgTrickleError> {
    let caller = super::helpers::outer_user_id();
    Spi::connect_mut(|client| {
        let rows = client.update(
        "SELECT (SELECT pg_catalog.jsonb_build_object(\
           'request_id', r.request_id, 'state', CASE WHEN r.state = 'RUNNING' AND NOT EXISTS (\
             SELECT 1 FROM pg_catalog.pg_stat_activity a WHERE a.pid = r.claim_pid \
               AND a.backend_start = r.claim_backend_start) THEN \
                 CASE WHEN r.cancel_requested AND NOT r.pending_during_run THEN 'CANCELLED' \
                   ELSE 'INTERRUPTED' END ELSE r.state END, \
           'claim_epoch', r.claim_epoch, 'pending_during_run', r.pending_during_run, \
           'cancel_requested', r.cancel_requested, \
           'claim_pid', CASE WHEN r.state = 'RUNNING' AND r.cancel_requested THEN r.claim_pid END, \
           'claim_backend_start', CASE WHEN r.state = 'RUNNING' AND r.cancel_requested THEN r.claim_backend_start END, \
           'last_error', r.last_error, 'completed_at', r.completed_at, \
           'next_eligible_at', g.next_eligible_at, \
           'consecutive_failures', COALESCE(g.consecutive_failures, 0), \
           'reported_covered_epoch', g.reported_covered_epoch, \
           'reported_covered_at', g.reported_covered_at, \
           'claim_churn_generation', r.claim_churn_generation, \
           'claim_churn_operations', r.claim_churn_operations, \
           'reported_churn_generation', g.reported_churn_generation, \
           'reported_churn_operations', g.reported_churn_operations, \
           'current_churn_generation', s.ann_churn_generation, \
           'current_churn_operations', s.ann_churn_operations, \
           'known_operations_since_reported_coverage', CASE \
             WHEN s.ann_churn_generation = g.reported_churn_generation \
               AND s.ann_churn_operations >= g.reported_churn_operations \
             THEN s.ann_churn_operations - g.reported_churn_operations ELSE NULL END, \
           'epoch_advances_since_reported_coverage', CASE \
             WHEN g.reported_covered_epoch IS NOT NULL AND s.ann_refresh_epoch >= g.reported_covered_epoch \
             THEN s.ann_refresh_epoch - g.reported_covered_epoch ELSE NULL END, \
           'stream_table_oid', r.root_relid, 'leaf_table_oid', r.leaf_relid, \
           'index_oid', r.index_relid, 'first_observed_epoch', r.first_observed_epoch, \
           'last_observed_epoch', r.last_observed_epoch, 'current_epoch', s.ann_refresh_epoch, \
           'requested_at', r.requested_at, 'last_requested_at', r.last_requested_at, \
           'identity_current', r.database_oid = (SELECT oid FROM pg_catalog.pg_database WHERE datname = pg_catalog.current_database()) \
             AND r.system_identifier = (SELECT system_identifier::text FROM pg_catalog.pg_control_system()) \
             AND r.root_relid = s.pgt_relid \
             AND EXISTS (WITH RECURSIVE storage(relid) AS (\
               SELECT s.pgt_relid UNION ALL SELECT h.inhrelid FROM pg_catalog.pg_inherits h \
               JOIN storage parent ON parent.relid = h.inhparent) \
               SELECT 1 FROM storage WHERE relid = r.leaf_relid) \
             AND CASE WHEN $3 THEN EXISTS (\
               SELECT 1 FROM pg_catalog.pg_index i \
               JOIN pg_catalog.pg_class idx ON idx.oid = i.indexrelid \
               JOIN pg_catalog.pg_am am ON am.oid = idx.relam \
               WHERE idx.oid = r.index_relid AND i.indrelid = r.leaf_relid \
                 AND idx.relkind = 'i' AND am.amname IN ('hnsw', 'ivfflat') \
                 AND i.indisvalid AND i.indisready AND i.indislive \
                 AND CASE WHEN pg_catalog.pg_relation_filenode(idx.oid) = r.index_filenode \
                   THEN pg_catalog.pg_get_indexdef(idx.oid) = r.index_definition ELSE false END) ELSE false END) \
         FROM pgtrickle.pgt_ann_maintenance_requests r \
         JOIN pgtrickle.pgt_stream_tables s ON s.pgt_id = r.pgt_id \
         JOIN pg_catalog.pg_class root ON root.oid = s.pgt_relid \
         LEFT JOIN pg_catalog.pg_class leaf ON leaf.oid = r.leaf_relid \
         LEFT JOIN pgtrickle.pgt_ann_maintenance_claims g ON g.pgt_id = r.pgt_id \
           AND g.leaf_relid = r.leaf_relid \
           AND g.index_key = pg_catalog.sha256(pg_catalog.convert_to(r.index_definition, 'UTF8')) \
         WHERE r.request_id = $1 \
           AND pg_catalog.has_schema_privilege($2, root.relnamespace, 'USAGE') \
           AND pg_catalog.has_table_privilege($2, root.oid, 'SELECT') \
           AND CASE WHEN leaf.oid IS NULL THEN pg_catalog.pg_has_role($2, root.relowner, 'USAGE') \
                    ELSE pg_catalog.has_schema_privilege($2, leaf.relnamespace, 'USAGE') \
                     AND pg_catalog.has_table_privilege($2, leaf.oid, 'MAINTAIN') END)",
        None,
        &[request_id.into(), caller.into(), check_index_identity.into()],
        )?;
        rows.first().get::<pgrx::JsonB>(1)
    })
    .map_err(|error| PgTrickleError::SpiError(error.to_string()))?
    .ok_or_else(|| PgTrickleError::NotFound(format!("request {request_id} is unavailable or not authorized")))
}

/// List authorized maintenance requests in request-ID order without exposing the private queue.
#[pg_extern(schema = "pgtrickle", security_definer)]
#[search_path(pgtrickle, pg_catalog, pg_temp)]
pub fn list_ann_maintenance_requests(
    after_request_id: i64,
    max_results: i32,
) -> Result<SetOfIterator<'static, pgrx::JsonB>, PgTrickleError> {
    if after_request_id < 0 || !(1..=1000).contains(&max_results) {
        return Err(PgTrickleError::InvalidArgument(
            "ANN request cursor must be nonnegative and page size must be between 1 and 1000"
                .into(),
        ));
    }
    let caller = super::helpers::outer_user_id();
    let ids = Spi::connect(|client| {
        let rows = client.select(
            "SELECT r.request_id FROM pgtrickle.pgt_ann_maintenance_requests r \
             JOIN pgtrickle.pgt_stream_tables s ON s.pgt_id = r.pgt_id \
             JOIN pg_catalog.pg_class root ON root.oid = s.pgt_relid \
             LEFT JOIN pg_catalog.pg_class leaf ON leaf.oid = r.leaf_relid \
             WHERE r.request_id > $1 \
               AND pg_catalog.has_schema_privilege($2, root.relnamespace, 'USAGE') \
               AND pg_catalog.has_table_privilege($2, root.oid, 'SELECT') \
               AND CASE WHEN leaf.oid IS NULL THEN pg_catalog.pg_has_role($2, root.relowner, 'USAGE') \
                        ELSE pg_catalog.has_schema_privilege($2, leaf.relnamespace, 'USAGE') \
                         AND pg_catalog.has_table_privilege($2, leaf.oid, 'MAINTAIN') END \
             ORDER BY r.request_id LIMIT $3",
            None,
            &[after_request_id.into(), caller.into(), max_results.into()],
        )?;
        let mut ids = Vec::new();
        for row in rows {
            if let Some(id) = row.get::<i64>(1)? {
                ids.push(id);
            }
        }
        Ok::<_, pgrx::spi::Error>(ids)
    })
    .map_err(|error| PgTrickleError::SpiError(error.to_string()))?;
    let statuses = ids
        .into_iter()
        .map(ann_maintenance_request_impl)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(SetOfIterator::new(statuses))
}

/// Cancel queued work or request cancellation of an active claim.
#[pg_extern(schema = "pgtrickle", security_definer)]
#[search_path(pgtrickle, pg_catalog, pg_temp)]
pub fn cancel_ann_maintenance(request_id: i64) -> pgrx::JsonB {
    cancel_ann_maintenance_impl(request_id)
        .unwrap_or_else(|error| pgrx::error!("cancel_ann_maintenance: {error}"))
}

fn cancel_ann_maintenance_impl(request_id: i64) -> Result<pgrx::JsonB, PgTrickleError> {
    ann_maintenance_request_impl(request_id)?;
    let updated = Spi::connect_mut(|client| {
        let rows = client.update(
            "UPDATE pgtrickle.pgt_ann_maintenance_requests r \
             SET cancel_requested = r.state = 'RUNNING' AND EXISTS (\
                   SELECT 1 FROM pg_catalog.pg_stat_activity a \
                   WHERE a.pid = r.claim_pid AND a.backend_start = r.claim_backend_start), \
                 state = CASE WHEN r.state = 'SUCCEEDED' THEN 'SUCCEEDED' \
                   WHEN r.state = 'RUNNING' AND EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity a \
                     WHERE a.pid = r.claim_pid AND a.backend_start = r.claim_backend_start) \
                     THEN 'RUNNING' ELSE 'CANCELLED' END, \
                 pending_during_run = false \
             WHERE r.request_id = $1 RETURNING r.request_id",
            Some(1),
            &[request_id.into()],
        )?;
        Ok::<_, pgrx::spi::Error>(!rows.is_empty())
    })
    .map_err(|error| PgTrickleError::SpiError(error.to_string()))?;
    if !updated {
        return Err(PgTrickleError::NotFound(format!(
            "request {request_id} is unavailable"
        )));
    }
    ann_maintenance_request_impl(request_id)
}

/// Claim an intent for execution by this PostgreSQL session.
#[pg_extern(schema = "pgtrickle", security_definer)]
#[search_path(pgtrickle, pg_catalog, pg_temp)]
pub fn claim_ann_maintenance(request_id: i64) -> pgrx::JsonB {
    claim_ann_maintenance_impl(request_id)
        .unwrap_or_else(|error| pgrx::error!("claim_ann_maintenance: {error}"))
}

fn claim_ann_maintenance_impl(request_id: i64) -> Result<pgrx::JsonB, PgTrickleError> {
    let status = ann_maintenance_request_impl(request_id)?;
    if status.0["identity_current"] != true {
        return Err(PgTrickleError::InvalidArgument(format!(
            "request {request_id} no longer identifies the requested index"
        )));
    }
    let caller = super::helpers::outer_user_id();
    let claimed = Spi::connect_mut(|client| {
        let guard = client.update(
            "INSERT INTO pgtrickle.pgt_ann_maintenance_claims \
               (pgt_id, leaf_relid, index_key, request_id, claim_pid, claim_backend_start, next_eligible_at) \
             SELECT r.pgt_id, r.leaf_relid, pg_catalog.sha256(pg_catalog.convert_to(r.index_definition, 'UTF8')), \
               r.request_id, pg_catalog.pg_backend_pid(), \
               (SELECT backend_start FROM pg_catalog.pg_stat_activity WHERE pid = pg_catalog.pg_backend_pid()), \
               pg_catalog.clock_timestamp() + interval '30 seconds' \
             FROM pgtrickle.pgt_ann_maintenance_requests r WHERE r.request_id = $1 \
             ON CONFLICT (pgt_id, leaf_relid, index_key) DO UPDATE \
               SET request_id = EXCLUDED.request_id, claim_pid = EXCLUDED.claim_pid, \
                   claim_backend_start = EXCLUDED.claim_backend_start, \
                   next_eligible_at = pg_catalog.clock_timestamp() + \
                     (30 * (1 << LEAST(pgtrickle.pgt_ann_maintenance_claims.consecutive_failures::integer + \
                       CASE WHEN pgtrickle.pgt_ann_maintenance_claims.claim_pid IS NULL THEN 0 ELSE 1 END, 5))) * interval '1 second', \
                   consecutive_failures = LEAST(pgtrickle.pgt_ann_maintenance_claims.consecutive_failures + \
                     CASE WHEN pgtrickle.pgt_ann_maintenance_claims.claim_pid IS NULL THEN 0 ELSE 1 END, 6) \
             WHERE (pgtrickle.pgt_ann_maintenance_claims.next_eligible_at IS NULL \
                 OR pgtrickle.pgt_ann_maintenance_claims.next_eligible_at <= pg_catalog.clock_timestamp()) \
               AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity a \
               WHERE a.pid = pgtrickle.pgt_ann_maintenance_claims.claim_pid \
                 AND a.backend_start = pgtrickle.pgt_ann_maintenance_claims.claim_backend_start) \
             RETURNING request_id",
            Some(1),
            &[request_id.into()],
        )?;
        if guard.is_empty() {
            return Ok::<_, pgrx::spi::Error>(false);
        }
        let rows = client.update(
            "UPDATE pgtrickle.pgt_ann_maintenance_requests r \
             SET state = 'RUNNING', claim_pid = pg_catalog.pg_backend_pid(), \
                 claim_backend_start = (SELECT backend_start FROM pg_catalog.pg_stat_activity \
                   WHERE pid = pg_catalog.pg_backend_pid()), \
                 claim_role = $2, claim_epoch = (SELECT s.ann_refresh_epoch \
                   FROM pgtrickle.pgt_stream_tables s WHERE s.pgt_id = r.pgt_id), \
                 claim_churn_generation = (SELECT s.ann_churn_generation \
                   FROM pgtrickle.pgt_stream_tables s WHERE s.pgt_id = r.pgt_id), \
                 claim_churn_operations = (SELECT s.ann_churn_operations \
                   FROM pgtrickle.pgt_stream_tables s WHERE s.pgt_id = r.pgt_id), \
                 pending_during_run = false, cancel_requested = false, last_error = NULL \
             WHERE r.request_id = $1 AND (r.state IN ('REQUESTED', 'FAILED') \
               OR (r.state = 'RUNNING' AND (NOT r.cancel_requested OR r.pending_during_run) \
                 AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity a \
                 WHERE a.pid = r.claim_pid AND a.backend_start = r.claim_backend_start))) \
             RETURNING r.request_id",
            Some(1),
            &[request_id.into(), caller.into()],
        )?;
        Ok::<_, pgrx::spi::Error>(!rows.is_empty())
    })
    .map_err(|error| PgTrickleError::SpiError(error.to_string()))?;
    if !claimed {
        return Err(PgTrickleError::InvalidArgument(format!(
            "request {request_id} or its index is already claimed, is cooling down, or the request is completed"
        )));
    }
    ann_maintenance_request_impl(request_id)
}

/// Record the outcome reported by the session that claimed an intent.
#[pg_extern(schema = "pgtrickle", security_definer)]
#[search_path(pgtrickle, pg_catalog, pg_temp)]
pub fn finish_ann_maintenance(request_id: i64, succeeded: bool, error_message: &str) {
    finish_ann_maintenance_impl(request_id, succeeded, error_message)
        .unwrap_or_else(|error| pgrx::error!("finish_ann_maintenance: {error}"));
}

fn finish_ann_maintenance_impl(
    request_id: i64,
    succeeded: bool,
    error_message: &str,
) -> Result<(), PgTrickleError> {
    if error_message.len() > 2048
        || (succeeded && !error_message.is_empty())
        || (!succeeded && error_message.is_empty())
    {
        return Err(PgTrickleError::InvalidArgument("provide an empty error for success or a nonempty error of at most 2048 bytes for failure".into()));
    }
    if succeeded {
        // A revoked caller may report failure, but cannot claim successful coverage.
        ann_maintenance_request_impl(request_id)?;
    }
    let caller = super::helpers::outer_user_id();
    let finished = Spi::connect_mut(|client| {
        let rows = client.update(
            "WITH finished AS (UPDATE pgtrickle.pgt_ann_maintenance_requests r \
             SET state = CASE WHEN NOT $2 AND r.cancel_requested \
                 THEN CASE WHEN r.pending_during_run THEN 'REQUESTED' ELSE 'CANCELLED' END \
               WHEN NOT $2 THEN 'FAILED' \
               WHEN r.pending_during_run THEN 'REQUESTED' ELSE 'SUCCEEDED' END, \
               last_error = CASE WHEN $2 THEN NULL ELSE $3 END, \
               completed_at = CASE WHEN $2 THEN pg_catalog.clock_timestamp() ELSE r.completed_at END, \
               claim_pid = NULL, claim_backend_start = NULL, claim_role = NULL, cancel_requested = false \
             WHERE r.request_id = $1 AND r.state = 'RUNNING' AND r.claim_role = $4 \
               AND r.claim_pid = pg_catalog.pg_backend_pid() \
               AND r.claim_backend_start = (SELECT backend_start FROM pg_catalog.pg_stat_activity \
                 WHERE pid = pg_catalog.pg_backend_pid()) \
             RETURNING r.request_id, r.claim_epoch, r.claim_churn_generation, r.claim_churn_operations) \
             UPDATE pgtrickle.pgt_ann_maintenance_claims guard \
             SET request_id = NULL, claim_pid = NULL, claim_backend_start = NULL, \
                 next_eligible_at = pg_catalog.clock_timestamp() + CASE WHEN $2 \
                   THEN interval '5 minutes' \
                   ELSE (30 * (1 << LEAST(guard.consecutive_failures::integer, 5))) * interval '1 second' END, \
                 consecutive_failures = CASE WHEN $2 THEN 0 \
                   ELSE LEAST(guard.consecutive_failures + 1, 6) END, \
                 reported_covered_epoch = CASE WHEN $2 THEN finished.claim_epoch \
                   ELSE guard.reported_covered_epoch END, \
                 reported_churn_generation = CASE WHEN $2 THEN finished.claim_churn_generation \
                   ELSE guard.reported_churn_generation END, \
                 reported_churn_operations = CASE WHEN $2 THEN finished.claim_churn_operations \
                   ELSE guard.reported_churn_operations END, \
                 reported_covered_at = CASE WHEN $2 THEN pg_catalog.clock_timestamp() \
                   ELSE guard.reported_covered_at END \
             FROM finished \
             WHERE guard.request_id = finished.request_id \
               AND guard.claim_pid = pg_catalog.pg_backend_pid() \
               AND guard.claim_backend_start = (SELECT backend_start FROM pg_catalog.pg_stat_activity \
                 WHERE pid = pg_catalog.pg_backend_pid()) \
             RETURNING guard.request_id",
            Some(1),
            &[request_id.into(), succeeded.into(), error_message.into(), caller.into()],
        )?;
        Ok::<_, pgrx::spi::Error>(!rows.is_empty())
    })
    .map_err(|error| PgTrickleError::SpiError(error.to_string()))?;
    if !finished {
        return Err(PgTrickleError::InvalidArgument(format!(
            "request {request_id} is not claimed by this session and role"
        )));
    }
    Ok(())
}
