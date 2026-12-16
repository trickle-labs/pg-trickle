-- pg_trickle v0.109.0 -> v0.111.0
-- #1519 Phase 5 / #1562: Three-identity generation model decoupling semantic
-- query evolution, physical storage replacement, and #1516 cost comparability,
-- plus durable frozen execution contract persistence across reinitialization.

ALTER TABLE pgtrickle.pgt_refresh_history
    ADD COLUMN IF NOT EXISTS cost_model_generation BIGINT;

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

ALTER TABLE pgtrickle.pgt_shadow_builds
    ADD COLUMN IF NOT EXISTS start_semantic_gen BIGINT NOT NULL DEFAULT 1,
    ADD COLUMN IF NOT EXISTS start_storage_gen BIGINT NOT NULL DEFAULT 1,
    ADD COLUMN IF NOT EXISTS start_cost_model_gen BIGINT NOT NULL DEFAULT 1,
    ADD COLUMN IF NOT EXISTS frozen_contract JSONB;
