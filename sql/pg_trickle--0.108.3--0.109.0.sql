-- pg_trickle v0.108.3 -> v0.109.0
ALTER TABLE pgtrickle.pgt_scheduler_jobs
    ADD COLUMN member_failure_recorded BOOLEAN NOT NULL DEFAULT false;

ALTER TABLE pgtrickle.pgt_stream_tables
    ADD COLUMN IF NOT EXISTS recovery_generation BIGINT NOT NULL DEFAULT 0
        CHECK (recovery_generation >= 0);

ALTER TABLE pgtrickle.pgt_scheduler_jobs
    ADD COLUMN IF NOT EXISTS member_recovery_generations BIGINT[] NOT NULL DEFAULT '{}'::BIGINT[];

-- Local WAL slots are removed only after their retirement has committed.
CREATE TABLE IF NOT EXISTS pgtrickle.pgt_wal_slot_retirements (
    slot_name            TEXT PRIMARY KEY,
    source_relid         OID NOT NULL,
    capture_instance_id  TEXT NOT NULL,
    queued_at            TIMESTAMPTZ NOT NULL DEFAULT now()
);
REVOKE ALL ON TABLE pgtrickle.pgt_wal_slot_retirements FROM PUBLIC;
SELECT pg_catalog.pg_extension_config_dump(
    'pgtrickle.pgt_wal_slot_retirements', 'WHERE false'
);

-- Add the metric-aware embedding helper without changing legacy calls.
CREATE TABLE pgtrickle.pgt_centroid_states (
    pgt_id BIGINT PRIMARY KEY REFERENCES pgtrickle.pgt_stream_tables(pgt_id) ON DELETE CASCADE,
    stream_relid OID NOT NULL,
    defining_query TEXT NOT NULL,
    contract_generation BIGINT NOT NULL,
    schema_version SMALLINT NOT NULL,
    materialized_xid XID8,
    baseline_frontier JSONB,
    last_change_limit_rebase BOOLEAN NOT NULL DEFAULT FALSE,
    cost_rescan_active BOOLEAN NOT NULL DEFAULT FALSE,
    cost_rescan_xid XID8,
    status TEXT NOT NULL CHECK (status IN ('BUILDING', 'READY'))
);
CREATE TABLE pgtrickle.pgt_centroid_groups (
    pgt_id BIGINT NOT NULL REFERENCES pgtrickle.pgt_centroid_states(pgt_id) ON DELETE CASCADE,
    row_id BYTEA NOT NULL,
    group_count BIGINT NOT NULL CHECK (group_count >= 0),
    state DOUBLE PRECISION[] NOT NULL,
    state_checksum TEXT NOT NULL,
    PRIMARY KEY (pgt_id, row_id),
    CHECK (array_ndims(state) = 1 AND array_lower(state, 1) = 1
           AND cardinality(state) BETWEEN 5 AND 32003
           AND (cardinality(state) - 3) % 2 = 0
           AND array_position(state, NULL::double precision) IS NULL
           AND state[1] >= 0 AND state[1] <= group_count AND state[1] = trunc(state[1]))
);
REVOKE ALL ON TABLE pgtrickle.pgt_centroid_states, pgtrickle.pgt_centroid_groups FROM PUBLIC;
SELECT pg_catalog.pg_extension_config_dump('pgtrickle.pgt_centroid_states', 'WHERE false');
SELECT pg_catalog.pg_extension_config_dump('pgtrickle.pgt_centroid_groups', 'WHERE false');

CREATE FUNCTION pgtrickle._centroid_initialization_sql("query" text)
RETURNS text STABLE STRICT LANGUAGE c AS 'MODULE_PATHNAME', '_centroid_initialization_sql_wrapper';

CREATE FUNCTION pgtrickle._centroid_staging_sql("query" text)
RETURNS text STABLE STRICT LANGUAGE c AS 'MODULE_PATHNAME', '_centroid_staging_sql_wrapper';

CREATE FUNCTION pgtrickle._centroid_stage_state("stream_table" oid)
RETURNS text STRICT SECURITY DEFINER SET search_path TO pgtrickle, pg_catalog, pg_temp
LANGUAGE c AS 'MODULE_PATHNAME', '_centroid_stage_state_wrapper';
REVOKE ALL ON FUNCTION pgtrickle._centroid_stage_state(oid) FROM PUBLIC;

CREATE FUNCTION pgtrickle._centroid_prepare_state("stream_table" oid)
RETURNS text STRICT SECURITY DEFINER SET search_path TO pgtrickle, pg_catalog, pg_temp
LANGUAGE c AS 'MODULE_PATHNAME', '_centroid_prepare_state_wrapper';
REVOKE ALL ON FUNCTION pgtrickle._centroid_prepare_state(oid) FROM PUBLIC;

CREATE FUNCTION pgtrickle._centroid_delta_sql("stream_table" oid, "previous" text, "next" text)
RETURNS text STRICT SECURITY DEFINER SET search_path TO pgtrickle, pg_catalog, pg_temp
LANGUAGE c AS 'MODULE_PATHNAME', '_centroid_delta_sql_wrapper';
REVOKE ALL ON FUNCTION pgtrickle._centroid_delta_sql(oid, text, text) FROM PUBLIC;

CREATE FUNCTION pgtrickle._centroid_stage_delta("stream_table" oid, "previous" text, "next" text)
RETURNS text STRICT SECURITY DEFINER SET search_path TO pgtrickle, pg_catalog, pg_temp
LANGUAGE c AS 'MODULE_PATHNAME', '_centroid_stage_delta_wrapper';
REVOKE ALL ON FUNCTION pgtrickle._centroid_stage_delta(oid, text, text) FROM PUBLIC;

CREATE FUNCTION pgtrickle._centroid_stage_candidates("stream_table" oid, "previous" text, "next" text)
RETURNS text STRICT SECURITY DEFINER SET search_path TO pgtrickle, pg_catalog, pg_temp
LANGUAGE c AS 'MODULE_PATHNAME', '_centroid_stage_candidates_wrapper';
REVOKE ALL ON FUNCTION pgtrickle._centroid_stage_candidates(oid, text, text) FROM PUBLIC;

CREATE FUNCTION pgtrickle._centroid_candidate_sql("stream_table" oid, "previous" text, "next" text)
RETURNS text STRICT SECURITY DEFINER SET search_path TO pgtrickle, pg_catalog, pg_temp
LANGUAGE c AS 'MODULE_PATHNAME', '_centroid_candidate_sql_wrapper';
REVOKE ALL ON FUNCTION pgtrickle._centroid_candidate_sql(oid, text, text) FROM PUBLIC;

CREATE FUNCTION pgtrickle._centroid_delta_step("state" double precision[], "values" real[], "sign" smallint)
RETURNS double precision[] IMMUTABLE PARALLEL SAFE
LANGUAGE c AS 'MODULE_PATHNAME', '_centroid_delta_step_wrapper';

CREATE AGGREGATE pgtrickle._centroid_delta(real[], smallint) (
    SFUNC = pgtrickle._centroid_delta_step,
    STYPE = double precision[],
    INITCOND = '{}',
    PARALLEL = UNSAFE
);

CREATE FUNCTION pgtrickle._centroid_init_raw("delta" double precision[], "dimensions" integer)
RETURNS double precision[] IMMUTABLE PARALLEL SAFE
LANGUAGE c AS 'MODULE_PATHNAME', '_centroid_init_raw_wrapper';

CREATE FUNCTION pgtrickle._centroid_init("delta" double precision[], "dimensions" integer)
RETURNS double precision[] LANGUAGE SQL IMMUTABLE PARALLEL SAFE AS $$
    SELECT pgtrickle._centroid_init_raw(
        CASE WHEN $1 IS NULL OR (pg_catalog.cardinality($1) > 0 AND
                 (pg_catalog.array_ndims($1) IS DISTINCT FROM 1 OR pg_catalog.array_lower($1, 1) IS DISTINCT FROM 1))
             THEN NULL::double precision[] ELSE $1 END, $2)
$$;

GRANT EXECUTE ON FUNCTION pgtrickle._centroid_delta_step(double precision[], real[], smallint) TO PUBLIC;
GRANT EXECUTE ON FUNCTION pgtrickle._centroid_delta(real[], smallint) TO PUBLIC;
GRANT EXECUTE ON FUNCTION pgtrickle._centroid_init_raw(double precision[], integer) TO PUBLIC;
GRANT EXECUTE ON FUNCTION pgtrickle._centroid_init(double precision[], integer) TO PUBLIC;

CREATE FUNCTION pgtrickle._centroid_finalize_raw("state" double precision[], "dimensions" integer)
RETURNS real[] IMMUTABLE PARALLEL SAFE
LANGUAGE c AS 'MODULE_PATHNAME', '_centroid_finalize_raw_wrapper';

CREATE FUNCTION pgtrickle._centroid_check_count("state" double precision[], "group_count" bigint, "dimensions" integer)
RETURNS double precision[] IMMUTABLE PARALLEL SAFE
LANGUAGE c AS 'MODULE_PATHNAME', '_centroid_check_count_wrapper';
REVOKE ALL ON FUNCTION pgtrickle._centroid_check_count(double precision[], bigint, integer) FROM PUBLIC;

CREATE FUNCTION pgtrickle._centroid_finalize("state" double precision[], "dimensions" integer)
RETURNS real[] LANGUAGE SQL IMMUTABLE PARALLEL SAFE AS $$
    SELECT pgtrickle._centroid_finalize_raw(
        CASE WHEN $1 IS NULL OR pg_catalog.array_ndims($1) IS DISTINCT FROM 1
                   OR pg_catalog.array_lower($1, 1) IS DISTINCT FROM 1
             THEN NULL::double precision[] ELSE $1 END, $2)
$$;

CREATE FUNCTION pgtrickle._centroid_merge_raw("previous" double precision[], "delta" double precision[], "dimensions" integer, "new_group" boolean)
RETURNS double precision[] IMMUTABLE PARALLEL SAFE
LANGUAGE c AS 'MODULE_PATHNAME', '_centroid_merge_raw_wrapper';

CREATE FUNCTION pgtrickle._centroid_merge("previous" double precision[], "delta" double precision[], "dimensions" integer, "new_group" boolean)
RETURNS double precision[] LANGUAGE SQL IMMUTABLE PARALLEL SAFE AS $$
    SELECT pgtrickle._centroid_merge_raw(
        CASE WHEN $1 IS NULL OR $2 IS NULL
                   OR (pg_catalog.cardinality($1) > 0 AND
                       (pg_catalog.array_ndims($1) IS DISTINCT FROM 1 OR pg_catalog.array_lower($1, 1) IS DISTINCT FROM 1))
                   OR (pg_catalog.cardinality($2) > 0 AND
                       (pg_catalog.array_ndims($2) IS DISTINCT FROM 1 OR pg_catalog.array_lower($2, 1) IS DISTINCT FROM 1))
             THEN NULL::double precision[] ELSE $1 END,
        $2, $3, $4)
$$;

CREATE FUNCTION pgtrickle._centroid_rebase_reason_raw(
    "count" bigint, "operations" bigint, "changes" bigint, "sums" double precision[], "magnitudes" double precision[]
) RETURNS text IMMUTABLE PARALLEL SAFE
LANGUAGE c AS 'MODULE_PATHNAME', '_centroid_rebase_reason_raw_wrapper';

CREATE FUNCTION pgtrickle._centroid_rebase_reason(
    "count" bigint, "operations" bigint, "changes" bigint, "sums" double precision[], "magnitudes" double precision[]
) RETURNS text LANGUAGE SQL IMMUTABLE PARALLEL SAFE AS $$
    SELECT CASE WHEN pg_catalog.array_ndims($4) IS DISTINCT FROM 1
                      OR pg_catalog.array_ndims($5) IS DISTINCT FROM 1
                      OR pg_catalog.array_lower($4, 1) IS DISTINCT FROM 1
                      OR pg_catalog.array_lower($5, 1) IS DISTINCT FROM 1
                THEN 'INVALID_STATE'
                ELSE pgtrickle._centroid_rebase_reason_raw($1, $2, $3, $4, $5)
           END
$$;

REVOKE EXECUTE ON FUNCTION pgtrickle._centroid_initialization_sql(text) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION pgtrickle._centroid_staging_sql(text) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION pgtrickle._centroid_finalize_raw(double precision[], integer) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION pgtrickle._centroid_finalize(double precision[], integer) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION pgtrickle._centroid_merge_raw(double precision[], double precision[], integer, boolean) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION pgtrickle._centroid_merge(double precision[], double precision[], integer, boolean) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION pgtrickle._centroid_rebase_reason_raw(bigint, bigint, bigint, double precision[], double precision[]) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION pgtrickle._centroid_rebase_reason(bigint, bigint, bigint, double precision[], double precision[]) FROM PUBLIC;

ALTER TABLE pgtrickle.pgt_stream_tables
    ADD COLUMN IF NOT EXISTS ann_refresh_epoch BIGINT DEFAULT 0
        CHECK (ann_refresh_epoch IS NULL OR ann_refresh_epoch >= 0),
    ADD COLUMN IF NOT EXISTS ann_churn_generation BIGINT DEFAULT 0
        CHECK (ann_churn_generation IS NULL OR ann_churn_generation >= 0),
    ADD COLUMN IF NOT EXISTS ann_churn_operations BIGINT DEFAULT 0
        CHECK (ann_churn_operations IS NULL OR ann_churn_operations >= 0);

CREATE TABLE pgtrickle.pgt_ann_maintenance_requests (
    request_id BIGSERIAL PRIMARY KEY,
    pgt_id BIGINT NOT NULL REFERENCES pgtrickle.pgt_stream_tables(pgt_id) ON DELETE CASCADE,
    database_oid OID NOT NULL,
    system_identifier TEXT NOT NULL,
    root_relid OID NOT NULL,
    leaf_relid OID NOT NULL,
    index_relid OID NOT NULL,
    index_filenode OID NOT NULL,
    index_definition TEXT NOT NULL,
    first_observed_epoch BIGINT,
    last_observed_epoch BIGINT,
    state TEXT NOT NULL DEFAULT 'REQUESTED' CHECK (state IN ('REQUESTED', 'RUNNING', 'SUCCEEDED', 'FAILED', 'CANCELLED')),
    claim_pid INTEGER,
    claim_backend_start TIMESTAMPTZ,
    claim_role OID,
    claim_epoch BIGINT,
    claim_churn_generation BIGINT,
    claim_churn_operations BIGINT,
    pending_during_run BOOLEAN NOT NULL DEFAULT FALSE,
    cancel_requested BOOLEAN NOT NULL DEFAULT FALSE,
    last_error TEXT,
    completed_at TIMESTAMPTZ,
    requested_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    last_requested_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (pgt_id, index_relid, index_filenode)
);
REVOKE ALL ON TABLE pgtrickle.pgt_ann_maintenance_requests FROM PUBLIC;
SELECT pg_catalog.pg_extension_config_dump('pgtrickle.pgt_ann_maintenance_requests', 'WHERE false');

-- Serialize claims for the same leaf and index definition across REINDEX swaps.
CREATE TABLE pgtrickle.pgt_ann_maintenance_claims (
    pgt_id BIGINT NOT NULL REFERENCES pgtrickle.pgt_stream_tables(pgt_id) ON DELETE CASCADE,
    leaf_relid OID NOT NULL,
    index_key BYTEA NOT NULL,
    request_id BIGINT REFERENCES pgtrickle.pgt_ann_maintenance_requests(request_id) ON DELETE CASCADE,
    claim_pid INTEGER,
    claim_backend_start TIMESTAMPTZ,
    next_eligible_at TIMESTAMPTZ,
    reported_covered_epoch BIGINT CHECK (reported_covered_epoch IS NULL OR reported_covered_epoch >= 0),
    reported_churn_generation BIGINT,
    reported_churn_operations BIGINT,
    reported_covered_at TIMESTAMPTZ,
    consecutive_failures SMALLINT NOT NULL DEFAULT 0 CHECK (consecutive_failures BETWEEN 0 AND 6),
    PRIMARY KEY (pgt_id, leaf_relid, index_key)
);
REVOKE ALL ON TABLE pgtrickle.pgt_ann_maintenance_claims FROM PUBLIC;
SELECT pg_catalog.pg_extension_config_dump('pgtrickle.pgt_ann_maintenance_claims', 'WHERE false');

CREATE FUNCTION pgtrickle.request_ann_maintenance(stream_table oid, index_oid oid)
RETURNS bigint STRICT SECURITY DEFINER
SET search_path TO pgtrickle, pg_catalog, pg_temp
LANGUAGE c AS 'MODULE_PATHNAME', 'request_ann_maintenance_wrapper';
REVOKE EXECUTE ON FUNCTION pgtrickle.request_ann_maintenance(oid, oid) FROM PUBLIC;
CREATE FUNCTION pgtrickle.request_ann_maintenance_if_needed(
    stream_table oid, index_oid oid, estimated_rows bigint,
    estimate_generation bigint, estimate_operations bigint
) RETURNS jsonb STRICT SECURITY DEFINER
SET search_path TO pgtrickle, pg_catalog, pg_temp
LANGUAGE c AS 'MODULE_PATHNAME', 'request_ann_maintenance_if_needed_wrapper';
REVOKE EXECUTE ON FUNCTION pgtrickle.request_ann_maintenance_if_needed(oid, oid, bigint, bigint, bigint) FROM PUBLIC;
CREATE FUNCTION pgtrickle.ann_maintenance_request(request_id bigint)
RETURNS jsonb STRICT SECURITY DEFINER
SET search_path TO pgtrickle, pg_catalog, pg_temp
LANGUAGE c AS 'MODULE_PATHNAME', 'ann_maintenance_request_wrapper';
REVOKE EXECUTE ON FUNCTION pgtrickle.ann_maintenance_request(bigint) FROM PUBLIC;
CREATE FUNCTION pgtrickle.list_ann_maintenance_requests(after_request_id bigint, max_results integer)
RETURNS SETOF jsonb STRICT SECURITY DEFINER
SET search_path TO pgtrickle, pg_catalog, pg_temp
LANGUAGE c AS 'MODULE_PATHNAME', 'list_ann_maintenance_requests_wrapper';
REVOKE EXECUTE ON FUNCTION pgtrickle.list_ann_maintenance_requests(bigint, integer) FROM PUBLIC;
CREATE FUNCTION pgtrickle.cancel_ann_maintenance(request_id bigint)
RETURNS jsonb STRICT SECURITY DEFINER
SET search_path TO pgtrickle, pg_catalog, pg_temp
LANGUAGE c AS 'MODULE_PATHNAME', 'cancel_ann_maintenance_wrapper';
REVOKE EXECUTE ON FUNCTION pgtrickle.cancel_ann_maintenance(bigint) FROM PUBLIC;
CREATE FUNCTION pgtrickle.claim_ann_maintenance(request_id bigint)
RETURNS jsonb STRICT SECURITY DEFINER
SET search_path TO pgtrickle, pg_catalog, pg_temp
LANGUAGE c AS 'MODULE_PATHNAME', 'claim_ann_maintenance_wrapper';
REVOKE EXECUTE ON FUNCTION pgtrickle.claim_ann_maintenance(bigint) FROM PUBLIC;
CREATE FUNCTION pgtrickle.finish_ann_maintenance(request_id bigint, succeeded boolean, error_message text)
RETURNS void STRICT SECURITY DEFINER
SET search_path TO pgtrickle, pg_catalog, pg_temp
LANGUAGE c AS 'MODULE_PATHNAME', 'finish_ann_maintenance_wrapper';
REVOKE EXECUTE ON FUNCTION pgtrickle.finish_ann_maintenance(bigint, boolean, text) FROM PUBLIC;

CREATE FUNCTION pgtrickle.embedding_stream_table_v2(
    name TEXT, source_table TEXT, vector_column TEXT, metric TEXT,
    options JSONB DEFAULT NULL, dry_run BOOLEAN DEFAULT false
) RETURNS TABLE(action TEXT)
LANGUAGE c AS 'MODULE_PATHNAME', 'embedding_stream_table_v2_wrapper';
REVOKE EXECUTE ON FUNCTION pgtrickle.embedding_stream_table_v2(text, text, text, text, jsonb, boolean) FROM PUBLIC;

ALTER TABLE pgtrickle.pgt_distance_subscriptions
    ADD COLUMN pgt_id BIGINT REFERENCES pgtrickle.pgt_stream_tables(pgt_id) ON DELETE CASCADE,
    DROP CONSTRAINT pgt_distance_subscriptions_pkey,
    DROP CONSTRAINT pgt_distance_subscriptions_op_check,
    DROP CONSTRAINT pgt_distance_subscriptions_threshold_check,
    ADD CONSTRAINT pgt_distance_subscriptions_pgt_id_channel_key UNIQUE (pgt_id, channel);

-- Legacy threshold values may have been corrupted by the old parameter
-- binding. Preserve every row, but require explicit re-registration.
CREATE UNIQUE INDEX IF NOT EXISTS pgt_distance_subscriptions_legacy_name_channel_idx
    ON pgtrickle.pgt_distance_subscriptions (stream_table, channel) WHERE pgt_id IS NULL;

ALTER TABLE pgtrickle.pgt_distance_subscriptions
    ADD CONSTRAINT pgt_distance_subscriptions_op_check
        CHECK (op IN ('<->', '<=>', '<#>', '<+>', '<~>', '<%>')) NOT VALID,
    ADD CONSTRAINT pgt_distance_subscriptions_threshold_check
        CHECK (threshold NOT IN ('NaN'::float8, 'Infinity'::float8, '-Infinity'::float8)) NOT VALID;

DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM pgtrickle.pgt_distance_subscriptions WHERE pgt_id IS NULL) THEN
        RAISE WARNING 'Legacy distance subscriptions are retained inactive because their thresholds may be incorrect; inspect and re-register them';
    END IF;
END $$;

ALTER FUNCTION pgtrickle.subscribe_distance(text, text, text, text, text, double precision)
    SECURITY DEFINER SET search_path = pgtrickle, pg_catalog, pg_temp; -- nosemgrep: sql.security-definer.present -- pinned path; caller ownership is checked.
ALTER FUNCTION pgtrickle.unsubscribe_distance(text, text)
    SECURITY DEFINER SET search_path = pgtrickle, pg_catalog, pg_temp; -- nosemgrep: sql.security-definer.present -- pinned path; caller ownership is checked.
ALTER FUNCTION pgtrickle.list_distance_subscriptions(text)
    SECURITY DEFINER SET search_path = pgtrickle, pg_catalog, pg_temp; -- nosemgrep: sql.security-definer.present -- pinned path; results are owner-filtered.

CREATE FUNCTION pgtrickle.vector_stream_status_v2() RETURNS SETOF jsonb
LANGUAGE c STRICT SECURITY DEFINER SET search_path = pgtrickle, pg_catalog, pg_temp
AS 'MODULE_PATHNAME', 'vector_stream_status_v2_wrapper';
CREATE FUNCTION pgtrickle.ann_index_status_v2() RETURNS SETOF jsonb
LANGUAGE c STRICT SECURITY DEFINER SET search_path = pgtrickle, pg_catalog, pg_temp
AS 'MODULE_PATHNAME', 'ann_index_status_v2_wrapper';
GRANT EXECUTE ON FUNCTION pgtrickle.vector_stream_status_v2() TO PUBLIC;
GRANT EXECUTE ON FUNCTION pgtrickle.ann_index_status_v2() TO PUBLIC;

-- v0.108.3 materializations predate the JSONB finite/non-finite state
-- retained by newer DIFFERENTIAL SUM/AVG operators. Do not advance their
-- frontiers using that new planner until a protected FULL rebuild has seeded
-- the missing state. Match conservatively: comments, whitespace, qualified
-- calls and existing aliases may surround the aggregate name.
-- No source rows, storage relations, publication bindings or CDC buffers are
-- dropped by this migration.
UPDATE pgtrickle.pgt_stream_tables AS st
   SET needs_reinit = TRUE, updated_at = now()
 WHERE st.refresh_mode = 'DIFFERENTIAL'
   AND st.defining_query ~* '(^|[^[:alnum:]_])(sum|avg)([^[:alnum:]_]|$)';

-- Install the opt-in partition-retention API and its pre-DDL guard.
CREATE OR REPLACE FUNCTION pgtrickle._on_ddl_start()
RETURNS event_trigger
LANGUAGE c
AS 'MODULE_PATHNAME', 'pg_trickle_on_ddl_start_wrapper';
REVOKE EXECUTE ON FUNCTION pgtrickle._on_ddl_start() FROM PUBLIC;

DO $migration$
BEGIN
    IF EXISTS (
        SELECT 1 FROM pg_catalog.pg_event_trigger
        WHERE evtname = 'pg_trickle_ddl_start_tracker'
          AND (evtevent <> 'ddl_command_start'
               OR evtfoid <> 'pgtrickle._on_ddl_start()'::pg_catalog.regprocedure)
    ) THEN
        RAISE EXCEPTION 'event trigger pg_trickle_ddl_start_tracker has an unexpected definition';
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_event_trigger
        WHERE evtname = 'pg_trickle_ddl_start_tracker'
    ) THEN
        CREATE EVENT TRIGGER pg_trickle_ddl_start_tracker
            ON ddl_command_start EXECUTE FUNCTION pgtrickle._on_ddl_start();
    END IF;
END
$migration$;

CREATE OR REPLACE FUNCTION pgtrickle.set_stream_table_partition_retention(
    name text, policy text, source_column text DEFAULT NULL, cutoff text DEFAULT NULL
) RETURNS void
LANGUAGE c SECURITY DEFINER
SET search_path TO pgtrickle, pg_catalog, pg_temp
AS 'MODULE_PATHNAME', 'set_stream_table_partition_retention_wrapper';

CREATE OR REPLACE FUNCTION pgtrickle.get_stream_table_partition_retention(name text)
RETURNS jsonb
LANGUAGE c STRICT SECURITY DEFINER
SET search_path TO pgtrickle, pg_catalog, pg_temp
AS 'MODULE_PATHNAME', 'get_stream_table_partition_retention_wrapper';

CREATE OR REPLACE FUNCTION pgtrickle.create_stream_table_with_retention(
    name text, query text, policy text, source_column text, cutoff text DEFAULT NULL,
    schedule text DEFAULT 'calculated'
) RETURNS void
LANGUAGE c SECURITY DEFINER
SET search_path TO pgtrickle, pg_catalog, pg_temp
AS 'MODULE_PATHNAME', 'create_stream_table_with_retention_wrapper';

REVOKE EXECUTE ON FUNCTION pgtrickle.set_stream_table_partition_retention(text, text, text, text) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION pgtrickle.get_stream_table_partition_retention(text) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION pgtrickle.create_stream_table_with_retention(text, text, text, text, text, text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION pgtrickle.set_stream_table_partition_retention(text, text, text, text) TO pgtrickle_admin;
GRANT EXECUTE ON FUNCTION pgtrickle.get_stream_table_partition_retention(text) TO pgtrickle_admin;
GRANT EXECUTE ON FUNCTION pgtrickle.create_stream_table_with_retention(text, text, text, text, text, text) TO pgtrickle_admin;

-- Consumer fuse observation state is durable across scheduler workers.
ALTER TABLE pgtrickle.pgt_stream_tables
    ADD COLUMN IF NOT EXISTS fuse_over_ceiling_cycles INT NOT NULL DEFAULT 0
        CHECK (fuse_over_ceiling_cycles >= 0);

-- Old refresh records cannot establish current contract provenance.
ALTER TABLE pgtrickle.pgt_refresh_history
    ADD COLUMN IF NOT EXISTS contract_generation BIGINT,
    ADD COLUMN IF NOT EXISTS cost_model_generation BIGINT;

-- #1519 Phase 5: Three-identity generation model decoupling semantic query
-- evolution, physical storage replacement, and #1516 cost comparability.
ALTER TABLE pgtrickle.pgt_stream_tables
    ADD COLUMN IF NOT EXISTS semantic_generation BIGINT NOT NULL DEFAULT 1 CHECK (semantic_generation > 0),
    ADD COLUMN IF NOT EXISTS storage_generation BIGINT NOT NULL DEFAULT 1 CHECK (storage_generation > 0),
    ADD COLUMN IF NOT EXISTS cost_model_generation BIGINT NOT NULL DEFAULT 1 CHECK (cost_model_generation > 0);

UPDATE pgtrickle.pgt_stream_tables
   SET semantic_generation = GREATEST(contract_generation, 1),
       cost_model_generation = GREATEST(contract_generation, 1)
 WHERE semantic_generation <> GREATEST(contract_generation, 1)
    OR cost_model_generation <> GREATEST(contract_generation, 1);

CREATE OR REPLACE FUNCTION pgtrickle._bump_contract_generation()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pgtrickle, pg_catalog, pg_temp
AS $$
DECLARE
    semantic_changed BOOLEAN;
    storage_changed BOOLEAN;
BEGIN
    semantic_changed :=
        ROW(OLD.pgt_name, OLD.pgt_schema, OLD.defining_query,
            OLD.original_query, OLD.refresh_mode, OLD.requested_refresh_mode,
            OLD.functions_used, OLD.topk_limit, OLD.topk_order_by,
            OLD.topk_offset, OLD.diamond_consistency,
            OLD.diamond_schedule_policy, OLD.has_keyless_source,
            OLD.requested_cdc_mode, OLD.is_append_only, OLD.scc_id,
            OLD.st_partition_key, OLD.temporal_mode, OLD.storage_backend,
            OLD.row_identity_version, OLD.row_probe_version,
            OLD.defining_search_path, OLD.orchestration_mode)
        IS DISTINCT FROM
        ROW(NEW.pgt_name, NEW.pgt_schema, NEW.defining_query,
            NEW.original_query, NEW.refresh_mode, NEW.requested_refresh_mode,
            NEW.functions_used, NEW.topk_limit, NEW.topk_order_by,
            NEW.topk_offset, NEW.diamond_consistency,
            NEW.diamond_schedule_policy, NEW.has_keyless_source,
            NEW.requested_cdc_mode, NEW.is_append_only, NEW.scc_id,
            NEW.st_partition_key, NEW.temporal_mode, NEW.storage_backend,
            NEW.row_identity_version, NEW.row_probe_version,
            NEW.defining_search_path, NEW.orchestration_mode);
    storage_changed :=
        ROW(OLD.pgt_relid, OLD.st_partition_key, OLD.storage_backend, OLD.storage_fillfactor)
        IS DISTINCT FROM
        ROW(NEW.pgt_relid, NEW.st_partition_key, NEW.storage_backend, NEW.storage_fillfactor);

    IF semantic_changed THEN
        NEW.semantic_generation := OLD.semantic_generation + 1;
        NEW.cost_model_generation := OLD.cost_model_generation + 1;
    END IF;
    IF storage_changed THEN
        NEW.storage_generation := OLD.storage_generation + 1;
    END IF;
    IF semantic_changed OR OLD.pgt_relid IS DISTINCT FROM NEW.pgt_relid THEN
        NEW.contract_generation := OLD.contract_generation + 1;
    END IF;
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS pgt_stream_tables_contract_generation
    ON pgtrickle.pgt_stream_tables;
CREATE TRIGGER pgt_stream_tables_contract_generation
BEFORE UPDATE OF pgt_relid, pgt_name, pgt_schema, defining_query,
    original_query, refresh_mode, requested_refresh_mode, functions_used,
    topk_limit, topk_order_by, topk_offset, diamond_consistency,
    diamond_schedule_policy, has_keyless_source, requested_cdc_mode,
    is_append_only, scc_id, st_partition_key, temporal_mode, storage_backend,
    storage_fillfactor, row_identity_version, row_probe_version,
    defining_search_path, orchestration_mode
ON pgtrickle.pgt_stream_tables
FOR EACH ROW EXECUTE FUNCTION pgtrickle._bump_contract_generation();

CREATE OR REPLACE FUNCTION pgtrickle._bump_dependency_contract_generation()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pgtrickle, pg_catalog, pg_temp
AS $$
BEGIN
    UPDATE pgtrickle.pgt_stream_tables
       SET contract_generation = contract_generation + 1,
           semantic_generation = semantic_generation + 1,
           cost_model_generation = cost_model_generation + 1
     WHERE pgt_id = CASE WHEN TG_OP = 'DELETE' THEN OLD.pgt_id ELSE NEW.pgt_id END;
    IF TG_OP = 'DELETE' THEN
        RETURN OLD;
    END IF;
    RETURN NEW;
END;
$$;

-- #1519 Phase 1: Durable non-cascading shadow-build lifecycle and cleanup inventory.
CREATE TABLE IF NOT EXISTS pgtrickle.pgt_shadow_builds (
    build_id              BIGSERIAL PRIMARY KEY,
    pgt_id                BIGINT NOT NULL,
    pgt_schema            TEXT NOT NULL,
    pgt_name              TEXT NOT NULL,
    generation            BIGINT NOT NULL,
    state                 TEXT NOT NULL CHECK (state IN (
                              'PREPARING', 'SNAPSHOT_FENCING', 'BUILDING',
                              'INDEXING', 'CATCHING_UP', 'STAGING_DIFF',
                              'CUTOVER', 'RETIRED_PENDING_DROP',
                              'COMPLETED', 'ABORTING', 'ABORTED', 'FAILED'
                          )),
    trigger_kind          TEXT NOT NULL CHECK (trigger_kind IN (
                              'SCHEDULED_FULL', 'MANUAL_FULL', 'ELECTIVE_AUTO'
                          )),
    owner_lock_key        BIGINT NOT NULL,
    worker_pid            INT,
    helper_pid            INT,
    live_relid            OID NOT NULL,
    shadow_relid          OID,
    shadow_table_name     TEXT NOT NULL,
    diff_relid            OID,
    diff_table_name       TEXT,
    retired_relid         OID,
    retired_table_name    TEXT,
    start_contract_gen    BIGINT NOT NULL,
    start_semantic_gen    BIGINT NOT NULL DEFAULT 1,
    start_storage_gen     BIGINT NOT NULL DEFAULT 1,
    start_cost_model_gen  BIGINT NOT NULL DEFAULT 1,
    frozen_contract       JSONB,
    storage_fingerprint   BYTEA NOT NULL,
    shadow_fingerprint    BYTEA,
    frozen_sources        JSONB NOT NULL,
    frozen_downstreams    BIGINT[] NOT NULL DEFAULT '{}',
    diff_from_frontier    JSONB,
    diff_to_frontier      JSONB,
    baseline_frontier     JSONB,
    shadow_frontier       JSONB,
    pin_frontier          JSONB,
    catchup_rounds        INT NOT NULL DEFAULT 0,
    no_progress_rounds    INT NOT NULL DEFAULT 0,
    last_catchup_rows     BIGINT NOT NULL DEFAULT 0,
    snapshot_queue_ms     BIGINT,
    snapshot_hold_ms      BIGINT,
    bulk_build_ms         BIGINT,
    index_build_ms        BIGINT,
    catchup_total_ms      BIGINT,
    diff_stage_ms         BIGINT,
    cutover_queue_ms      BIGINT,
    cutover_hold_ms       BIGINT,
    cutover_commit_ms     BIGINT,
    error_code            TEXT,
    error_detail          TEXT,
    started_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at          TIMESTAMPTZ
);
CREATE UNIQUE INDEX IF NOT EXISTS pgt_shadow_builds_one_active_per_st_idx
    ON pgtrickle.pgt_shadow_builds (pgt_id)
    WHERE state NOT IN ('COMPLETED', 'ABORTED', 'FAILED');
CREATE INDEX IF NOT EXISTS pgt_shadow_builds_active_pins_idx
    ON pgtrickle.pgt_shadow_builds (pgt_id)
    WHERE pin_frontier IS NOT NULL OR state = 'SNAPSHOT_FENCING';
REVOKE ALL ON TABLE pgtrickle.pgt_shadow_builds FROM PUBLIC;
SELECT pg_catalog.pg_extension_config_dump('pgtrickle.pgt_shadow_builds', 'WHERE false');

CREATE OR REPLACE FUNCTION pgtrickle.cancel_shadow_refresh(name text)
RETURNS boolean
LANGUAGE c STRICT SECURITY DEFINER
SET search_path TO pgtrickle, pg_catalog, pg_temp
AS 'MODULE_PATHNAME', 'cancel_shadow_refresh_wrapper';

REVOKE EXECUTE ON FUNCTION pgtrickle.cancel_shadow_refresh(text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION pgtrickle.cancel_shadow_refresh(text) TO pgtrickle_operator;

CREATE OR REPLACE FUNCTION pgtrickle._bounded_stage_scan(
    "pgt_id" bigint,
    "source_oid" oid,
    "new_lsn" pg_lsn,
    "mode" smallint
)
RETURNS SETOF record
LANGUAGE c STABLE STRICT SECURITY DEFINER
SET search_path TO pgtrickle, pg_catalog, pg_temp
AS 'MODULE_PATHNAME', '_bounded_stage_scan_wrapper';

GRANT EXECUTE ON FUNCTION pgtrickle._bounded_stage_scan(bigint, oid, pg_lsn, smallint) TO PUBLIC;

-- #1560 / OP-6: Concurrent shadow FULL operator API.
CREATE OR REPLACE FUNCTION pgtrickle."start_shadow_full_refresh"("name" text)
RETURNS bigint
LANGUAGE c STRICT SECURITY DEFINER
SET search_path TO pgtrickle, pg_catalog, pg_temp
AS 'MODULE_PATHNAME', 'start_shadow_full_refresh_wrapper';

REVOKE EXECUTE ON FUNCTION pgtrickle.start_shadow_full_refresh(text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION pgtrickle.start_shadow_full_refresh(text) TO pgtrickle_operator;

CREATE OR REPLACE FUNCTION pgtrickle."shadow_build_status"()
RETURNS TABLE (
    "build_id" bigint,
    "pgt_id" bigint,
    "pgt_name" text,
    "state" text,
    "trigger_kind" text,
    "started_at" timestamp with time zone,
    "updated_at" timestamp with time zone,
    "error_code" text,
    "error_detail" text,
    "diff_stage_ms" bigint,
    "cutover_queue_ms" bigint,
    "cutover_hold_ms" bigint,
    "cutover_commit_ms" bigint
)
LANGUAGE c STRICT SECURITY DEFINER
SET search_path TO pgtrickle, pg_catalog, pg_temp
AS 'MODULE_PATHNAME', 'shadow_build_status_wrapper';

REVOKE EXECUTE ON FUNCTION pgtrickle.shadow_build_status() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION pgtrickle.shadow_build_status() TO pgtrickle_operator;

CREATE OR REPLACE PROCEDURE pgtrickle."refresh_stream_table_concurrent"(p_name text)
LANGUAGE plpgsql
AS $$
DECLARE
    v_build_id bigint;
    v_state text;
    v_error_code text;
    v_error_detail text;
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'refresh_stream_table_concurrent requires READ COMMITTED isolation';
    END IF;

    SELECT pgtrickle.start_shadow_full_refresh(p_name) INTO v_build_id;
    LOOP
        SELECT s.state, s.error_code, s.error_detail
          INTO v_state, v_error_code, v_error_detail
          FROM pgtrickle.shadow_build_status() s
         WHERE s.build_id = v_build_id;

        IF v_state = 'COMPLETED' THEN
            RETURN;
        ELSIF v_state IN ('ABORTED', 'FAILED') THEN
            RAISE EXCEPTION 'concurrent shadow FULL build % ended in % (%): %',
                v_build_id, v_state, v_error_code, v_error_detail;
        END IF;
        PERFORM pg_catalog.pg_sleep(0.1);
    END LOOP;
END;
$$;

COMMENT ON PROCEDURE pgtrickle."refresh_stream_table_concurrent"(text) IS
    'Start and wait for an operator-requested concurrent shadow FULL refresh. Requires READ COMMITTED isolation.';

REVOKE EXECUTE ON PROCEDURE pgtrickle.refresh_stream_table_concurrent(text) FROM PUBLIC;
GRANT EXECUTE ON PROCEDURE pgtrickle.refresh_stream_table_concurrent(text) TO pgtrickle_operator;

-- Refresh stream_tables_info while preserving existing column positions and appending new v0.109.0 columns.
CREATE OR REPLACE VIEW pgtrickle.stream_tables_info AS
SELECT st.pgt_id,
       st.pgt_relid,
       st.pgt_name,
       st.pgt_schema,
       st.defining_query,
       st.original_query,
       st.schedule,
       st.refresh_mode,
       st.requested_refresh_mode,
       st.status,
       st.is_populated,
       st.data_timestamp,
       st.frontier,
       st.tentative_frontier,
       st.last_refresh_at,
       st.consecutive_errors,
       st.needs_reinit,
       st.auto_threshold,
       st.last_full_ms,
       st.functions_used,
       st.topk_limit,
       st.topk_order_by,
       st.topk_offset,
       st.diamond_consistency,
       st.diamond_schedule_policy,
       st.has_keyless_source,
       st.function_hashes,
       st.requested_cdc_mode,
       st.is_append_only,
       st.scc_id,
       st.last_fixpoint_iterations,
       st.max_differential_joins,
       st.max_delta_fraction,
       st.pooler_compatibility_mode,
       st.refresh_tier,
       st.effective_refresh_mode,
       st.fuse_mode,
       st.fuse_state,
       st.fuse_ceiling,
       st.fuse_sensitivity,
       st.blown_at,
       st.blow_reason,
       st.last_error_message,
       st.last_error_at,
       st.self_heal_work_mem_percent,
       st.self_heal_lock_backoff_exponent,
       st.self_heal_success_streak,
       st.last_error_code,
       st.last_error_retryable,
       st.downstream_publication_name,
       st.freshness_deadline_ms,
       st.target_freshness_mode,
       st.refresh_reason,
       st.refresh_reason_detail,
       st.st_partition_key,
       st.in_shadow_build,
       st.shadow_table_name,
       st.st_placement,
       st.temporal_mode,
       st.storage_backend,
       st.post_refresh_action,
       st.reindex_drift_threshold,
       st.rows_changed_since_last_reindex,
       st.last_reindex_at,
       st.column_lineage,
       st.defining_query_hash,
       st.storage_fillfactor,
       st.query_complexity_class,
       st.row_identity_version,
       st.row_probe_version,
       st.window_strategy,
       st.created_at,
       st.updated_at,
       st.defining_search_path,
       st.orchestration_mode,
       st.contract_generation,
       now() - st.last_refresh_at AS staleness,
       CASE WHEN st.schedule IS NOT NULL
                 AND st.schedule !~ '[\s@]'
            THEN EXTRACT(EPOCH FROM (now() - st.last_refresh_at)) >
                 pgtrickle.parse_duration_seconds(st.schedule)
            ELSE NULL::boolean
       END AS stale,
       CASE WHEN st.topk_limit IS NOT NULL THEN TRUE ELSE FALSE END AS is_topk,
       st.recovery_generation,
       st.ann_refresh_epoch,
       st.ann_churn_generation,
       st.ann_churn_operations,
       st.fuse_over_ceiling_cycles
FROM pgtrickle.pgt_stream_tables st;


-- Keep upgraded function definitions and execution attributes aligned with fresh installs.
CREATE OR REPLACE FUNCTION pgtrickle.row_identity_v2_recreation_preflight()
RETURNS JSONB
LANGUAGE plpgsql
SET search_path TO pgtrickle, pg_catalog, pg_temp
AS $row_identity_v2_recreation_preflight$
DECLARE
    v_checks JSONB[] := ARRAY[]::JSONB[];
    v_check JSONB;
    v_check_list JSONB;
    v_ok BOOLEAN;
    v_server_major INTEGER;
    v_bad_metadata BIGINT;
    v_bad_storage BIGINT;
    v_bad_buffers BIGINT;
    v_bad_sources BIGINT;
    v_bad_identity_types BIGINT;
    v_bad_indexes BIGINT;
    v_bad_index_sizes BIGINT;
    v_max_index_bytes BIGINT;
    v_scheduler_paused BOOLEAN;
    v_inventory_ack BOOLEAN;
    v_unacknowledged_consumers BIGINT;
    v_change_schema TEXT := COALESCE(
        current_setting('pg_trickle.change_buffer_schema', TRUE),
        'pgtrickle_changes'
    );
BEGIN
    IF NOT pgtrickle._row_identity_v2_admin() THEN
        RAISE EXCEPTION 'pg_trickle: recreation preflight requires the extension owner or superuser'
            USING ERRCODE = '42501';
    END IF;

    v_server_major := COALESCE(
        current_setting('server_version_num', TRUE), '0'
    )::INTEGER / 10000;
    SELECT count(*) INTO v_bad_metadata
      FROM (
          SELECT 1
            FROM pgtrickle.pgt_stream_tables
           WHERE row_identity_version IS DISTINCT FROM 3
              OR row_probe_version IS DISTINCT FROM 1
          UNION ALL
          SELECT 1
            FROM pgtrickle.pgt_change_buffers
           WHERE row_identity_version IS DISTINCT FROM 3
              OR row_probe_version IS DISTINCT FROM 1
      ) invalid_metadata;

    SELECT count(*) INTO v_bad_storage
      FROM pgtrickle.pgt_stream_tables st
      LEFT JOIN pg_attribute a
        ON a.attrelid = st.pgt_relid
       AND a.attname = '__pgt_row_id'
       AND a.attnum > 0
       AND NOT a.attisdropped
     WHERE a.atttypid IS DISTINCT FROM 'bytea'::regtype
        OR a.attnotnull IS DISTINCT FROM TRUE;

    SELECT count(*) INTO v_bad_buffers
      FROM pgtrickle.pgt_change_buffers cb
      LEFT JOIN pg_attribute a
        ON a.attrelid = to_regclass(format('%I.%I', v_change_schema, cb.buffer_key))
       AND a.attname = '__pgt_row_id'
       AND a.attnum > 0
       AND NOT a.attisdropped
     WHERE a.atttypid IS DISTINCT FROM 'bytea'::regtype
        OR a.attnotnull IS DISTINCT FROM TRUE;

    SELECT count(*) INTO v_bad_sources
      FROM pgtrickle.pgt_dependencies d
      LEFT JOIN pg_class c ON c.oid = d.source_relid
     WHERE d.source_type IN ('TABLE', 'STREAM_TABLE', 'VIEW', 'MATVIEW', 'FOREIGN_TABLE')
       AND c.oid IS NULL;

    SELECT count(*) INTO v_bad_identity_types
      FROM pgtrickle.pgt_dependencies d
      CROSS JOIN LATERAL unnest(COALESCE(d.columns_used, ARRAY[]::TEXT[])) AS u(column_name)
      LEFT JOIN pg_attribute a
        ON a.attrelid = d.source_relid
       AND a.attname = u.column_name
       AND a.attnum > 0
       AND NOT a.attisdropped
      LEFT JOIN pg_type t ON t.oid = a.atttypid
      LEFT JOIN pg_collation co ON co.oid = a.attcollation
     WHERE d.source_type IN ('TABLE', 'STREAM_TABLE', 'VIEW', 'MATVIEW', 'FOREIGN_TABLE')
       AND (
           a.attrelid IS NULL
           OR (
               t.typtype <> 'e'
               AND t.typname <> ALL (ARRAY[
                   'bool', 'int2', 'int4', 'int8', 'oid', 'float4', 'float8',
                   'numeric', 'text', 'varchar', 'bpchar', 'bytea', 'uuid',
                   'date', 'time', 'timestamp', 'timestamptz', 'timetz',
                   'interval', 'inet', 'cidr', 'macaddr', 'macaddr8',
                   'bit', 'varbit'
               ]::NAME[])
           )
               OR a.atttypmod IS NULL
               OR (co.oid IS NOT NULL AND co.collisdeterministic IS DISTINCT FROM TRUE)
       );

    SELECT count(*) INTO v_bad_indexes
      FROM pgtrickle.pgt_stream_tables st
     WHERE NOT EXISTS (
         SELECT 1
           FROM pg_index i
           JOIN pg_class ic ON ic.oid = i.indexrelid
           JOIN pg_am am ON am.oid = ic.relam
          WHERE i.indrelid = st.pgt_relid
            AND i.indisvalid
            AND i.indisready
            AND am.amname = 'btree'
            AND NOT (0 = ANY (i.indclass))
            AND pg_get_indexdef(i.indexrelid) LIKE '%__pgt_row_id%'
     );
    SELECT count(*) INTO v_bad_index_sizes
      FROM pgtrickle.pgt_stream_tables st
      JOIN pg_index i ON i.indrelid = st.pgt_relid
     WHERE i.indisvalid
       AND pg_get_indexdef(i.indexrelid) LIKE '%__pgt_row_id%'
       AND pg_relation_size(i.indexrelid) IS NULL;
    SELECT COALESCE(max(pg_relation_size(i.indexrelid)), 0)
      INTO v_max_index_bytes
      FROM pgtrickle.pgt_stream_tables st
      JOIN pg_index i ON i.indrelid = st.pgt_relid
     WHERE i.indisvalid
       AND pg_get_indexdef(i.indexrelid) LIKE '%__pgt_row_id%';

    v_scheduler_paused := COALESCE(
        current_setting('pg_trickle.enabled', TRUE), 'on'
    )::BOOLEAN = FALSE;
    SELECT COALESCE(bool_and(acknowledged), FALSE)
      INTO v_inventory_ack
      FROM pgtrickle.pgt_row_identity_v2_inventory
     WHERE inventory_id;
    SELECT count(*) INTO v_unacknowledged_consumers
      FROM pgtrickle.pgt_row_identity_v2_consumers
     WHERE NOT acknowledged;

    v_check := jsonb_build_object(
        'check', 'SUPPORTED_POSTGRESQL_MAJOR', 'ok', v_server_major = 18,
        'detail', format('server major=%s; V2 registry supports major 18', v_server_major)
    );
    v_checks := array_append(v_checks, v_check);
    v_checks := array_append(v_checks, jsonb_build_object(
        'check', 'IDENTITY_METADATA', 'ok', v_bad_metadata = 0,
        'detail', format('%s stream-table/buffer rows have stale or unknown version markers', v_bad_metadata)
    ));
    v_checks := array_append(v_checks, jsonb_build_object(
        'check', 'STORAGE_SCHEMA', 'ok', v_bad_storage = 0,
        'detail', format('%s stream tables lack __pgt_row_id BYTEA NOT NULL', v_bad_storage)
    ));
    v_checks := array_append(v_checks, jsonb_build_object(
        'check', 'BUFFER_SCHEMA', 'ok', v_bad_buffers = 0,
        'detail', format('%s change buffers lack __pgt_row_id BYTEA NOT NULL', v_bad_buffers)
    ));
    v_checks := array_append(v_checks, jsonb_build_object(
        'check', 'IDENTITY_TYPES_AND_COLLATIONS', 'ok', v_bad_identity_types = 0,
        'detail', format('%s source identity columns are missing, unsupported, or nondeterministically collated', v_bad_identity_types)
    ));
    v_checks := array_append(v_checks, jsonb_build_object(
        'check', 'SOURCE_KEY_ELIGIBILITY', 'ok', v_bad_sources = 0,
        'detail', format('%s source relations are missing; keyless sources remain valid and use exact full-ID matching', v_bad_sources)
    ));
    v_checks := array_append(v_checks, jsonb_build_object(
        'check', 'ROW_ID_INDEXES', 'ok', v_bad_indexes = 0 AND v_bad_index_sizes = 0,
        'detail', format('%s stream tables lack a valid row-id index; %s index sizes could not be read; largest=%s bytes', v_bad_indexes, v_bad_index_sizes, v_max_index_bytes)
    ));
    v_checks := array_append(v_checks, jsonb_build_object(
        'check', 'SCHEDULER_PAUSED', 'ok', v_scheduler_paused,
        'detail', CASE WHEN v_scheduler_paused
            THEN 'pg_trickle.enabled is off for this database'
            ELSE 'set pg_trickle.enabled=off and reload configuration before teardown'
        END
    ));
    v_checks := array_append(v_checks, jsonb_build_object(
        'check', 'EXTERNAL_CONSUMER_INVENTORY',
        'ok', v_inventory_ack AND v_unacknowledged_consumers = 0,
        'detail', format('inventory acknowledged=%s; unacknowledged consumers=%s', v_inventory_ack, v_unacknowledged_consumers)
    ));

    SELECT jsonb_agg(value) INTO v_check_list FROM unnest(v_checks) AS checks(value);
    SELECT COALESCE(bool_and((value ->> 'ok')::BOOLEAN), TRUE)
      INTO v_ok
      FROM unnest(v_checks) AS checks(value);

    RETURN jsonb_build_object(
        'ok', v_ok,
        'release', '0.87.17',
        'checks', COALESCE(v_check_list, '[]'::JSONB),
        'instructions', jsonb_build_array(
            'Pause the scheduler and wait for in-flight refreshes to drain.',
            'Export stream-table definitions and metadata before dropping anything.',
            'Drop V1 stream tables in reverse dependency order and clean only unused V1 buffers.',
            'Install and restart the v0.87.17 binary, then run ALTER EXTENSION pg_trickle UPDATE.',
            'Recreate stream tables in dependency order and perform fresh initial refreshes.',
            'Update every external consumer to BYTEA, resnapshot after refresh, and acknowledge completion.',
            'Writes made during the recreation window are not replayed; resume writes only after resnapshot.'
        )
    );
END
$row_identity_v2_recreation_preflight$;

CREATE OR REPLACE FUNCTION pgtrickle."canary_diff"(
    p_name text
)
RETURNS TABLE(
    row_source text,
    diff_row   text
)
LANGUAGE plpgsql
AS $$
DECLARE
    v_schema        text;
    v_table         text;
    v_canary        text;
    v_dot           int;
    v_live_oid      oid;
    v_canary_oid    oid;
    v_live_names    text[];
    v_canary_names  text[];
    v_live_columns  text;
    v_canary_columns text;
    v_sql           text;
BEGIN
    v_dot    := strpos(p_name, '.');
    IF v_dot > 0 THEN
        v_schema := substr(p_name, 1, v_dot - 1);
        v_table  := substr(p_name, v_dot + 1);
    ELSE
        v_schema := current_schema();
        v_table  := p_name;
    END IF;

    v_canary := '__pgt_canary_' || v_table;

    v_live_oid := to_regclass(format('%I.%I', v_schema, v_table));
    IF v_live_oid IS NULL THEN
        RAISE EXCEPTION 'Live stream table %.% does not exist', v_schema, v_table
            USING ERRCODE = '42P01';
    END IF;

    v_canary_oid := to_regclass(format('%I.%I', v_schema, v_canary));
    IF v_canary_oid IS NULL THEN
        RAISE EXCEPTION 'Canary stream table %.% does not exist', v_schema, v_canary
            USING ERRCODE = '42P01';
    END IF;

    SELECT
        array_agg(a.attname::text ORDER BY a.attnum),
        string_agg(format('%I', a.attname), ', ' ORDER BY a.attnum)
      INTO v_live_names, v_live_columns
      FROM pg_attribute a
     WHERE a.attrelid = v_live_oid
       AND a.attnum > 0
       AND NOT a.attisdropped
       AND left(a.attname::text, 6) <> '__pgt_';

    SELECT
        array_agg(a.attname::text ORDER BY a.attnum),
        string_agg(format('%I', a.attname), ', ' ORDER BY a.attnum)
      INTO v_canary_names, v_canary_columns
      FROM pg_attribute a
     WHERE a.attrelid = v_canary_oid
       AND a.attnum > 0
       AND NOT a.attisdropped
       AND left(a.attname::text, 6) <> '__pgt_';

    IF v_live_names IS NULL OR v_live_names IS DISTINCT FROM v_canary_names THEN
        RAISE EXCEPTION 'Live and canary stream tables have incompatible visible column names or order'
            USING ERRCODE = '42804';
    END IF;

    -- Compare typed visible values as multisets. Apply the side label only after
    -- EXCEPT ALL so it cannot prevent equal rows from cancelling.
    v_sql := format(
        'SELECT %L::text AS row_source, ROW(d.*)::text AS diff_row
           FROM (SELECT %s FROM %I.%I EXCEPT ALL SELECT %s FROM %I.%I) AS d
         UNION ALL
         SELECT %L::text, ROW(d.*)::text
           FROM (SELECT %s FROM %I.%I EXCEPT ALL SELECT %s FROM %I.%I) AS d',
        'live_only', v_live_columns, v_schema, v_table,
        v_canary_columns, v_schema, v_canary,
        'canary_only', v_canary_columns, v_schema, v_canary,
        v_live_columns, v_schema, v_table
    );

    BEGIN
        RETURN QUERY EXECUTE v_sql;
    EXCEPTION WHEN datatype_mismatch THEN
        RAISE EXCEPTION 'Live and canary stream tables have incompatible visible column types'
            USING ERRCODE = '42804';
    END;
END;
$$;

ALTER FUNCTION pgtrickle.write_and_refresh(text, text) SECURITY DEFINER;
ALTER FUNCTION pgtrickle.write_and_refresh(text, text) SET search_path TO pgtrickle, pg_catalog, pg_temp;
