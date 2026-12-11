-- We are now on a new postmaster and vector library, but the catalog must
-- still be at 0.8.7 until ALTER EXTENSION actually runs.
SELECT upgrade_assert((SELECT extversion = '0.8.7' FROM pg_extension WHERE extname = 'vector'), 'persisted old catalog');
SELECT upgrade_assert((SELECT default_version = '1.0.0' FROM pg_available_extensions WHERE name = 'vector'), 'new installed files');
SELECT upgrade_assert((SELECT metadata = upgrade_snapshot() FROM upgrade_saved), 'catalog and state survived restart');
ALTER EXTENSION vector UPDATE TO '1.0.0';
SELECT upgrade_assert((SELECT extversion = '1.0.0' FROM pg_extension WHERE extname = 'vector'), 'upgraded catalog');
SELECT upgrade_assert(vector_dims('{1:1}/2'::sparsevec) = 2, 'new 1.0.0 sparsevec function');
SELECT upgrade_assert((SELECT metadata = upgrade_snapshot() FROM upgrade_saved), 'upgrade preserved stream, index, subscription and centroid identity/state');
SET pg_trickle.enable_vector_agg = on;
SET pg_trickle.enable_centroid_state = on;
SET pg_trickle.refresh_strategy = 'differential';
SET pg_trickle.differential_max_change_ratio = 0;
SELECT upgrade_assert_rows();

CREATE FUNCTION upgrade_assert_refresh(target regclass, prior_id bigint) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM upgrade_assert((SELECT h.refresh_id > prior_id AND h.action = 'DIFFERENTIAL'
        AND h.status = 'COMPLETED' AND NOT h.was_full_fallback
        FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables t USING (pgt_id)
        WHERE t.pgt_relid = target ORDER BY h.refresh_id DESC LIMIT 1),
        'post-upgrade differential refresh: ' || target::text);
END
$$;

LISTEN pgvector_upgrade_crossing;
SELECT coalesce(max(refresh_id), 0) AS before_id FROM pgtrickle.pgt_refresh_history
\gset
INSERT INTO upgrade_src VALUES (5, 1, '[1,0]');
SELECT pgtrickle.refresh_stream_table('upgrade_rows');
SELECT pgtrickle.refresh_stream_table('upgrade_centroid');
SELECT upgrade_assert_refresh('upgrade_rows', :before_id);
SELECT upgrade_assert_refresh('upgrade_centroid', :before_id);
SELECT upgrade_assert_rows();

SELECT coalesce(max(refresh_id), 0) AS before_id FROM pgtrickle.pgt_refresh_history
\gset
UPDATE upgrade_src SET v = '[2,0]' WHERE id = 1;
SELECT pgtrickle.refresh_stream_table('upgrade_rows');
SELECT pgtrickle.refresh_stream_table('upgrade_centroid');
SELECT upgrade_assert_refresh('upgrade_rows', :before_id);
SELECT upgrade_assert_refresh('upgrade_centroid', :before_id);
SELECT upgrade_assert((SELECT h.merge_strategy_used = 'centroid_algebraic'
    FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables t USING (pgt_id)
    WHERE t.pgt_relid = 'upgrade_centroid'::regclass AND h.status = 'COMPLETED'
    ORDER BY h.refresh_id DESC LIMIT 1), 'post-upgrade algebraic refresh');
SELECT upgrade_assert_rows();

SELECT coalesce(max(refresh_id), 0) AS before_id FROM pgtrickle.pgt_refresh_history
\gset
DELETE FROM upgrade_src WHERE id = 5;
SELECT pgtrickle.refresh_stream_table('upgrade_rows');
SELECT pgtrickle.refresh_stream_table('upgrade_centroid');
SELECT upgrade_assert_refresh('upgrade_rows', :before_id);
SELECT upgrade_assert_refresh('upgrade_centroid', :before_id);
SELECT upgrade_assert_rows();
SELECT pgtrickle.refresh_stream_table('upgrade_rows');
SELECT pg_sleep(0.1);
UNLISTEN pgvector_upgrade_crossing;

SELECT upgrade_assert((SELECT count(*) = 2 AND bool_and(indisvalid AND indisready)
    FROM pg_index WHERE indexrelid IN ('upgrade_hnsw'::regclass, 'upgrade_ivf'::regclass)),
    'post-upgrade indexes ready and valid');
CREATE FUNCTION upgrade_assert_index(query_sql text, index_name text) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE line text; used_index boolean := false; nearest int;
BEGIN
    FOR line IN EXECUTE 'EXPLAIN ' || query_sql LOOP
        used_index := used_index OR strpos(line, index_name) > 0;
    END LOOP;
    PERFORM upgrade_assert(used_index, 'index eligible: ' || index_name);
    EXECUTE query_sql INTO nearest;
    PERFORM upgrade_assert(nearest = 1, 'index returns known nearest row: ' || index_name);
END
$$;
SET enable_seqscan = off;
SET enable_bitmapscan = off;
SET enable_indexscan = on;
SET ivfflat.probes = 1;
SELECT upgrade_assert_index(
    $$SELECT id FROM upgrade_rows ORDER BY embedding <-> '[2,0]'::vector LIMIT 1$$,
    'upgrade_hnsw');
SELECT upgrade_assert_index(
    $$SELECT id FROM upgrade_rows ORDER BY embedding <=> '[2,0]'::vector LIMIT 1$$,
    'upgrade_ivf');
