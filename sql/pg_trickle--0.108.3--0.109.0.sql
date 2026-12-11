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
    ADD COLUMN IF NOT EXISTS contract_generation BIGINT;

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
