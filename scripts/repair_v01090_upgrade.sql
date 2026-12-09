-- ============================================================================
-- pg_trickle 0.109.0 Catalog Repair Script (Issue #1614)
-- ============================================================================
-- Repairs PostgreSQL databases that were upgraded to v0.109.0 using an
-- unreleased / pre-fix migration script (e.g. commit a3b807d8) where
-- ALTER EXTENSION pg_trickle UPDATE TO '0.109.0' has already completed.
--
-- Usage:
--   psql -v ON_ERROR_STOP=1 -f scripts/repair_v01090_upgrade.sql <dbname>
--
-- Safe to run multiple times (idempotent) inside a single transaction.
-- Preserves existing dependent views on pgtrickle.stream_tables_info.
-- ============================================================================

BEGIN;

DO $$
DECLARE
    v_extversion text;
BEGIN
    SELECT e.extversion
      INTO v_extversion
      FROM pg_catalog.pg_extension e
     WHERE e.extname = 'pg_trickle';

    IF v_extversion IS NULL THEN
        RAISE EXCEPTION 'pg_trickle extension is not installed in database %', current_database();
    END IF;

    IF v_extversion <> '0.109.0' THEN
        RAISE EXCEPTION 'scripts/repair_v01090_upgrade.sql targets pg_trickle 0.109.0, found %', v_extversion;
    END IF;
END;
$$;

-- 1. Repair _centroid_* routine parameter names and STRICT attributes if needed.
--    Because PostgreSQL forbids changing input parameter names via
--    CREATE OR REPLACE FUNCTION, only recreate them when drift is detected.
DO $$
DECLARE
    v_needs_repair boolean;
    v_ext_oid oid;
    v_stmt text;
    v_drop_ext_objs text[] := ARRAY[
        'AGGREGATE pgtrickle._centroid_delta(real[], smallint)',
        'FUNCTION pgtrickle._centroid_init(double precision[], integer)',
        'FUNCTION pgtrickle._centroid_finalize(double precision[], integer)',
        'FUNCTION pgtrickle._centroid_merge(double precision[], double precision[], integer, boolean)',
        'FUNCTION pgtrickle._centroid_rebase_reason(bigint, bigint, bigint, double precision[], double precision[])',
        'FUNCTION pgtrickle._centroid_initialization_sql(text)',
        'FUNCTION pgtrickle._centroid_staging_sql(text)',
        'FUNCTION pgtrickle._centroid_stage_state(oid)',
        'FUNCTION pgtrickle._centroid_prepare_state(oid)',
        'FUNCTION pgtrickle._centroid_delta_sql(oid, text, text)',
        'FUNCTION pgtrickle._centroid_stage_delta(oid, text, text)',
        'FUNCTION pgtrickle._centroid_stage_candidates(oid, text, text)',
        'FUNCTION pgtrickle._centroid_candidate_sql(oid, text, text)',
        'FUNCTION pgtrickle._centroid_delta_step(double precision[], real[], smallint)',
        'FUNCTION pgtrickle._centroid_init_raw(double precision[], integer)',
        'FUNCTION pgtrickle._centroid_finalize_raw(double precision[], integer)',
        'FUNCTION pgtrickle._centroid_check_count(double precision[], bigint, integer)',
        'FUNCTION pgtrickle._centroid_merge_raw(double precision[], double precision[], integer, boolean)',
        'FUNCTION pgtrickle._centroid_rebase_reason_raw(bigint, bigint, bigint, double precision[], double precision[])'
    ];
    v_add_ext_objs text[] := ARRAY[
        'FUNCTION pgtrickle._centroid_initialization_sql(text)',
        'FUNCTION pgtrickle._centroid_staging_sql(text)',
        'FUNCTION pgtrickle._centroid_stage_state(oid)',
        'FUNCTION pgtrickle._centroid_prepare_state(oid)',
        'FUNCTION pgtrickle._centroid_delta_sql(oid, text, text)',
        'FUNCTION pgtrickle._centroid_stage_delta(oid, text, text)',
        'FUNCTION pgtrickle._centroid_stage_candidates(oid, text, text)',
        'FUNCTION pgtrickle._centroid_candidate_sql(oid, text, text)',
        'FUNCTION pgtrickle._centroid_delta_step(double precision[], real[], smallint)',
        'AGGREGATE pgtrickle._centroid_delta(real[], smallint)',
        'FUNCTION pgtrickle._centroid_init_raw(double precision[], integer)',
        'FUNCTION pgtrickle._centroid_init(double precision[], integer)',
        'FUNCTION pgtrickle._centroid_finalize_raw(double precision[], integer)',
        'FUNCTION pgtrickle._centroid_check_count(double precision[], bigint, integer)',
        'FUNCTION pgtrickle._centroid_finalize(double precision[], integer)',
        'FUNCTION pgtrickle._centroid_merge_raw(double precision[], double precision[], integer, boolean)',
        'FUNCTION pgtrickle._centroid_merge(double precision[], double precision[], integer, boolean)',
        'FUNCTION pgtrickle._centroid_rebase_reason_raw(bigint, bigint, bigint, double precision[], double precision[])',
        'FUNCTION pgtrickle._centroid_rebase_reason(bigint, bigint, bigint, double precision[], double precision[])'
    ];
    v_obj text;
    v_is_member boolean;
BEGIN
    SELECT oid INTO v_ext_oid
      FROM pg_catalog.pg_extension
     WHERE extname = 'pg_trickle';

    WITH expected(sig, argnames, is_strict) AS (
        VALUES
            ('pgtrickle._centroid_initialization_sql(text)', ARRAY['query'], true),
            ('pgtrickle._centroid_staging_sql(text)', ARRAY['query'], true),
            ('pgtrickle._centroid_stage_state(oid)', ARRAY['stream_table'], true),
            ('pgtrickle._centroid_prepare_state(oid)', ARRAY['stream_table'], true),
            ('pgtrickle._centroid_delta_sql(oid,text,text)', ARRAY['stream_table','previous','next'], true),
            ('pgtrickle._centroid_stage_delta(oid,text,text)', ARRAY['stream_table','previous','next'], true),
            ('pgtrickle._centroid_stage_candidates(oid,text,text)', ARRAY['stream_table','previous','next'], true),
            ('pgtrickle._centroid_candidate_sql(oid,text,text)', ARRAY['stream_table','previous','next'], true),
            ('pgtrickle._centroid_delta_step(double precision[],real[],smallint)', ARRAY['state','values','sign'], false),
            ('pgtrickle._centroid_init_raw(double precision[],integer)', ARRAY['delta','dimensions'], false),
            ('pgtrickle._centroid_init(double precision[],integer)', ARRAY['delta','dimensions'], false),
            ('pgtrickle._centroid_finalize_raw(double precision[],integer)', ARRAY['state','dimensions'], false),
            ('pgtrickle._centroid_check_count(double precision[],bigint,integer)', ARRAY['state','group_count','dimensions'], false),
            ('pgtrickle._centroid_finalize(double precision[],integer)', ARRAY['state','dimensions'], false),
            ('pgtrickle._centroid_merge_raw(double precision[],double precision[],integer,boolean)', ARRAY['previous','delta','dimensions','new_group'], false),
            ('pgtrickle._centroid_merge(double precision[],double precision[],integer,boolean)', ARRAY['previous','delta','dimensions','new_group'], false),
            ('pgtrickle._centroid_rebase_reason_raw(bigint,bigint,bigint,double precision[],double precision[])', ARRAY['count','operations','changes','sums','magnitudes'], false),
            ('pgtrickle._centroid_rebase_reason(bigint,bigint,bigint,double precision[],double precision[])', ARRAY['count','operations','changes','sums','magnitudes'], false)
    )
    SELECT EXISTS (
        SELECT 1
          FROM expected e
          LEFT JOIN pg_catalog.pg_proc p ON p.oid = to_regprocedure(e.sig)
         WHERE p.oid IS NULL
            OR p.proargnames IS DISTINCT FROM e.argnames
            OR p.proisstrict IS DISTINCT FROM e.is_strict
    ) INTO v_needs_repair;

    IF v_needs_repair THEN
        FOREACH v_obj IN ARRAY v_drop_ext_objs LOOP
            IF v_obj LIKE 'AGGREGATE %' THEN
                SELECT EXISTS (
                    SELECT 1 FROM pg_catalog.pg_depend d
                     WHERE d.refobjid = v_ext_oid AND d.deptype = 'e'
                       AND d.objid = to_regprocedure(regexp_replace(v_obj, '^AGGREGATE ', ''))
                ) INTO v_is_member;
            ELSE
                SELECT EXISTS (
                    SELECT 1 FROM pg_catalog.pg_depend d
                     WHERE d.refobjid = v_ext_oid AND d.deptype = 'e'
                       AND d.objid = to_regprocedure(regexp_replace(v_obj, '^FUNCTION ', ''))
                ) INTO v_is_member;
            END IF;
            IF v_is_member THEN
                EXECUTE format('ALTER EXTENSION pg_trickle DROP %s', v_obj);
            END IF;
        END LOOP;

        DROP AGGREGATE IF EXISTS pgtrickle._centroid_delta(real[], smallint);
        DROP FUNCTION IF EXISTS pgtrickle._centroid_init(double precision[], integer);
        DROP FUNCTION IF EXISTS pgtrickle._centroid_finalize(double precision[], integer);
        DROP FUNCTION IF EXISTS pgtrickle._centroid_merge(double precision[], double precision[], integer, boolean);
        DROP FUNCTION IF EXISTS pgtrickle._centroid_rebase_reason(bigint, bigint, bigint, double precision[], double precision[]);
        DROP FUNCTION IF EXISTS pgtrickle._centroid_initialization_sql(text);
        DROP FUNCTION IF EXISTS pgtrickle._centroid_staging_sql(text);
        DROP FUNCTION IF EXISTS pgtrickle._centroid_stage_state(oid);
        DROP FUNCTION IF EXISTS pgtrickle._centroid_prepare_state(oid);
        DROP FUNCTION IF EXISTS pgtrickle._centroid_delta_sql(oid, text, text);
        DROP FUNCTION IF EXISTS pgtrickle._centroid_stage_delta(oid, text, text);
        DROP FUNCTION IF EXISTS pgtrickle._centroid_stage_candidates(oid, text, text);
        DROP FUNCTION IF EXISTS pgtrickle._centroid_candidate_sql(oid, text, text);
        DROP FUNCTION IF EXISTS pgtrickle._centroid_delta_step(double precision[], real[], smallint);
        DROP FUNCTION IF EXISTS pgtrickle._centroid_init_raw(double precision[], integer);
        DROP FUNCTION IF EXISTS pgtrickle._centroid_finalize_raw(double precision[], integer);
        DROP FUNCTION IF EXISTS pgtrickle._centroid_check_count(double precision[], bigint, integer);
        DROP FUNCTION IF EXISTS pgtrickle._centroid_merge_raw(double precision[], double precision[], integer, boolean);
        DROP FUNCTION IF EXISTS pgtrickle._centroid_rebase_reason_raw(bigint, bigint, bigint, double precision[], double precision[]);

        CREATE FUNCTION pgtrickle._centroid_initialization_sql("query" text)
        RETURNS text STABLE STRICT LANGUAGE c AS 'pg_trickle', '_centroid_initialization_sql_wrapper';

        CREATE FUNCTION pgtrickle._centroid_staging_sql("query" text)
        RETURNS text STABLE STRICT LANGUAGE c AS 'pg_trickle', '_centroid_staging_sql_wrapper';

        CREATE FUNCTION pgtrickle._centroid_stage_state("stream_table" oid)
        RETURNS text STRICT SECURITY DEFINER SET search_path TO pgtrickle, pg_catalog, pg_temp
        LANGUAGE c AS 'pg_trickle', '_centroid_stage_state_wrapper';

        CREATE FUNCTION pgtrickle._centroid_prepare_state("stream_table" oid)
        RETURNS text STRICT SECURITY DEFINER SET search_path TO pgtrickle, pg_catalog, pg_temp
        LANGUAGE c AS 'pg_trickle', '_centroid_prepare_state_wrapper';

        CREATE FUNCTION pgtrickle._centroid_delta_sql("stream_table" oid, "previous" text, "next" text)
        RETURNS text STRICT SECURITY DEFINER SET search_path TO pgtrickle, pg_catalog, pg_temp
        LANGUAGE c AS 'pg_trickle', '_centroid_delta_sql_wrapper';

        CREATE FUNCTION pgtrickle._centroid_stage_delta("stream_table" oid, "previous" text, "next" text)
        RETURNS text STRICT SECURITY DEFINER SET search_path TO pgtrickle, pg_catalog, pg_temp
        LANGUAGE c AS 'pg_trickle', '_centroid_stage_delta_wrapper';

        CREATE FUNCTION pgtrickle._centroid_stage_candidates("stream_table" oid, "previous" text, "next" text)
        RETURNS text STRICT SECURITY DEFINER SET search_path TO pgtrickle, pg_catalog, pg_temp
        LANGUAGE c AS 'pg_trickle', '_centroid_stage_candidates_wrapper';

        CREATE FUNCTION pgtrickle._centroid_candidate_sql("stream_table" oid, "previous" text, "next" text)
        RETURNS text STRICT SECURITY DEFINER SET search_path TO pgtrickle, pg_catalog, pg_temp
        LANGUAGE c AS 'pg_trickle', '_centroid_candidate_sql_wrapper';

        CREATE FUNCTION pgtrickle._centroid_delta_step("state" double precision[], "values" real[], "sign" smallint)
        RETURNS double precision[] IMMUTABLE PARALLEL SAFE
        LANGUAGE c AS 'pg_trickle', '_centroid_delta_step_wrapper';

        CREATE AGGREGATE pgtrickle._centroid_delta(real[], smallint) (
            SFUNC = pgtrickle._centroid_delta_step,
            STYPE = double precision[],
            INITCOND = '{}',
            PARALLEL = UNSAFE
        );

        CREATE FUNCTION pgtrickle._centroid_init_raw("delta" double precision[], "dimensions" integer)
        RETURNS double precision[] IMMUTABLE PARALLEL SAFE
        LANGUAGE c AS 'pg_trickle', '_centroid_init_raw_wrapper';

        CREATE FUNCTION pgtrickle._centroid_init("delta" double precision[], "dimensions" integer)
        RETURNS double precision[] LANGUAGE SQL IMMUTABLE PARALLEL SAFE AS $fn$
            SELECT pgtrickle._centroid_init_raw(
                CASE WHEN $1 IS NULL OR (pg_catalog.cardinality($1) > 0 AND
                         (pg_catalog.array_ndims($1) IS DISTINCT FROM 1 OR pg_catalog.array_lower($1, 1) IS DISTINCT FROM 1))
                     THEN NULL::double precision[] ELSE $1 END, $2)
        $fn$;

        CREATE FUNCTION pgtrickle._centroid_finalize_raw("state" double precision[], "dimensions" integer)
        RETURNS real[] IMMUTABLE PARALLEL SAFE
        LANGUAGE c AS 'pg_trickle', '_centroid_finalize_raw_wrapper';

        CREATE FUNCTION pgtrickle._centroid_check_count("state" double precision[], "group_count" bigint, "dimensions" integer)
        RETURNS double precision[] IMMUTABLE PARALLEL SAFE
        LANGUAGE c AS 'pg_trickle', '_centroid_check_count_wrapper';

        CREATE FUNCTION pgtrickle._centroid_finalize("state" double precision[], "dimensions" integer)
        RETURNS real[] LANGUAGE SQL IMMUTABLE PARALLEL SAFE AS $fn$
            SELECT pgtrickle._centroid_finalize_raw(
                CASE WHEN $1 IS NULL OR pg_catalog.array_ndims($1) IS DISTINCT FROM 1
                           OR pg_catalog.array_lower($1, 1) IS DISTINCT FROM 1
                     THEN NULL::double precision[] ELSE $1 END, $2)
        $fn$;

        CREATE FUNCTION pgtrickle._centroid_merge_raw("previous" double precision[], "delta" double precision[], "dimensions" integer, "new_group" boolean)
        RETURNS double precision[] IMMUTABLE PARALLEL SAFE
        LANGUAGE c AS 'pg_trickle', '_centroid_merge_raw_wrapper';

        CREATE FUNCTION pgtrickle._centroid_merge("previous" double precision[], "delta" double precision[], "dimensions" integer, "new_group" boolean)
        RETURNS double precision[] LANGUAGE SQL IMMUTABLE PARALLEL SAFE AS $fn$
            SELECT pgtrickle._centroid_merge_raw(
                CASE WHEN $1 IS NULL OR $2 IS NULL
                           OR (pg_catalog.cardinality($1) > 0 AND
                               (pg_catalog.array_ndims($1) IS DISTINCT FROM 1 OR pg_catalog.array_lower($1, 1) IS DISTINCT FROM 1))
                           OR (pg_catalog.cardinality($2) > 0 AND
                               (pg_catalog.array_ndims($2) IS DISTINCT FROM 1 OR pg_catalog.array_lower($2, 1) IS DISTINCT FROM 1))
                     THEN NULL::double precision[] ELSE $1 END,
                $2, $3, $4)
        $fn$;

        CREATE FUNCTION pgtrickle._centroid_rebase_reason_raw(
            "count" bigint, "operations" bigint, "changes" bigint, "sums" double precision[], "magnitudes" double precision[]
        ) RETURNS text IMMUTABLE PARALLEL SAFE
        LANGUAGE c AS 'pg_trickle', '_centroid_rebase_reason_raw_wrapper';

        CREATE FUNCTION pgtrickle._centroid_rebase_reason(
            "count" bigint, "operations" bigint, "changes" bigint, "sums" double precision[], "magnitudes" double precision[]
        ) RETURNS text LANGUAGE SQL IMMUTABLE PARALLEL SAFE AS $fn$
            SELECT CASE WHEN pg_catalog.array_ndims($4) IS DISTINCT FROM 1
                              OR pg_catalog.array_ndims($5) IS DISTINCT FROM 1
                              OR pg_catalog.array_lower($4, 1) IS DISTINCT FROM 1
                              OR pg_catalog.array_lower($5, 1) IS DISTINCT FROM 1
                        THEN 'INVALID_STATE'
                        ELSE pgtrickle._centroid_rebase_reason_raw($1, $2, $3, $4, $5)
                   END
        $fn$;

        FOREACH v_obj IN ARRAY v_add_ext_objs LOOP
            EXECUTE format('ALTER EXTENSION pg_trickle ADD %s', v_obj);
        END LOOP;
    END IF;
END;
$$;

REVOKE ALL ON FUNCTION pgtrickle._centroid_stage_state(oid) FROM PUBLIC;
REVOKE ALL ON FUNCTION pgtrickle._centroid_prepare_state(oid) FROM PUBLIC;
REVOKE ALL ON FUNCTION pgtrickle._centroid_delta_sql(oid, text, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION pgtrickle._centroid_stage_delta(oid, text, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION pgtrickle._centroid_stage_candidates(oid, text, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION pgtrickle._centroid_candidate_sql(oid, text, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION pgtrickle._centroid_check_count(double precision[], bigint, integer) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION pgtrickle._centroid_initialization_sql(text) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION pgtrickle._centroid_staging_sql(text) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION pgtrickle._centroid_finalize_raw(double precision[], integer) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION pgtrickle._centroid_finalize(double precision[], integer) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION pgtrickle._centroid_merge_raw(double precision[], double precision[], integer, boolean) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION pgtrickle._centroid_merge(double precision[], double precision[], integer, boolean) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION pgtrickle._centroid_rebase_reason_raw(bigint, bigint, bigint, double precision[], double precision[]) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION pgtrickle._centroid_rebase_reason(bigint, bigint, bigint, double precision[], double precision[]) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION pgtrickle._centroid_delta_step(double precision[], real[], smallint) TO PUBLIC;
GRANT EXECUTE ON FUNCTION pgtrickle._centroid_delta(real[], smallint) TO PUBLIC;
GRANT EXECUTE ON FUNCTION pgtrickle._centroid_init_raw(double precision[], integer) TO PUBLIC;
GRANT EXECUTE ON FUNCTION pgtrickle._centroid_init(double precision[], integer) TO PUBLIC;

-- 2. Ensure Shadow FULL API routines exist, belong to pg_trickle extension, and have canonical ACLs.
CREATE OR REPLACE FUNCTION pgtrickle."start_shadow_full_refresh"("name" text)
RETURNS bigint
LANGUAGE c STRICT SECURITY DEFINER
SET search_path TO pgtrickle, pg_catalog, pg_temp
AS 'pg_trickle', 'start_shadow_full_refresh_wrapper';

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
AS 'pg_trickle', 'shadow_build_status_wrapper';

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

GRANT EXECUTE ON FUNCTION pgtrickle.cancel_shadow_refresh(text) TO pgtrickle_operator;

DO $$
DECLARE
    v_ext_oid oid;
    v_obj text;
    v_proc_oid oid;
    v_objs text[] := ARRAY[
        'FUNCTION pgtrickle.start_shadow_full_refresh(text)',
        'FUNCTION pgtrickle.shadow_build_status()',
        'PROCEDURE pgtrickle.refresh_stream_table_concurrent(text)'
    ];
BEGIN
    SELECT oid INTO v_ext_oid
      FROM pg_catalog.pg_extension
     WHERE extname = 'pg_trickle';

    FOREACH v_obj IN ARRAY v_objs LOOP
        v_proc_oid := to_regprocedure(regexp_replace(v_obj, '^(FUNCTION|PROCEDURE) ', ''));
        IF v_proc_oid IS NOT NULL AND NOT EXISTS (
            SELECT 1 FROM pg_catalog.pg_depend d
             WHERE d.refobjid = v_ext_oid AND d.deptype = 'e' AND d.objid = v_proc_oid
        ) THEN
            EXECUTE format('ALTER EXTENSION pg_trickle ADD %s', v_obj);
        END IF;
    END LOOP;
END;
$$;

-- 3. Refresh stream_tables_info while preserving column positions 1..79
--    and appending the five new v0.109.0 columns at 80..84.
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

COMMIT;
