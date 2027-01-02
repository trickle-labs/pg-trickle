-- The real old library is installed in this container. All objects and
-- private centroid state survive the subsequent PostgreSQL restart.
CREATE EXTENSION IF NOT EXISTS pg_trickle CASCADE;
CREATE EXTENSION vector VERSION '0.8.7';
CREATE FUNCTION upgrade_assert(ok boolean, witness text) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
    IF ok IS DISTINCT FROM true THEN
        RAISE EXCEPTION 'pgvector upgrade assertion failed: %', witness;
    END IF;
END
$$;
SELECT upgrade_assert((SELECT extversion = '0.8.7' FROM pg_extension WHERE extname = 'vector'), 'source catalog version');
SET pg_trickle.enable_vector_agg = on;
SET pg_trickle.enable_centroid_state = on;
SET pg_trickle.refresh_strategy = 'differential';
SET pg_trickle.differential_max_change_ratio = 0;
CREATE TABLE upgrade_src (id int PRIMARY KEY, grp int, v vector(2));
INSERT INTO upgrade_src VALUES
    (1, 1, '[1,0]'), (2, 1, '[0,2]'), (3, 2, '[2,2]'), (4, 2, '[4,4]');
SELECT pgtrickle.create_stream_table(
    'upgrade_rows', $$SELECT id, grp, v AS embedding FROM upgrade_src$$,
    '24h', 'DIFFERENTIAL');
SELECT pgtrickle.create_stream_table(
    'upgrade_centroid', $$SELECT grp, avg(v) AS centroid FROM upgrade_src GROUP BY grp$$,
    '24h', 'DIFFERENTIAL');
CREATE INDEX upgrade_hnsw ON upgrade_rows USING hnsw (embedding vector_l2_ops);
CREATE INDEX upgrade_ivf ON upgrade_rows USING ivfflat (embedding vector_cosine_ops) WITH (lists=2);
SELECT pgtrickle.subscribe_distance(
    'public.upgrade_rows', 'pgvector_upgrade_crossing', 'embedding', '[1,0]', '<->', 0.5);
-- Bootstrap an algebraic state and prove it actually advances before upgrade.
UPDATE pgtrickle.pgt_stream_tables SET frontier = NULL WHERE pgt_relid = 'upgrade_centroid'::regclass;
SELECT pgtrickle.refresh_stream_table('upgrade_centroid');
UPDATE upgrade_src SET v = '[6,6]' WHERE id = 4;
SELECT pgtrickle.refresh_stream_table('upgrade_rows');
SELECT pgtrickle.refresh_stream_table('upgrade_centroid');
SELECT upgrade_assert((SELECT h.merge_strategy_used = 'centroid_algebraic'
    FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables t USING (pgt_id)
    WHERE t.pgt_relid = 'upgrade_centroid'::regclass AND h.status = 'COMPLETED'
    ORDER BY h.refresh_id DESC LIMIT 1), 'old algebraic refresh');
CREATE FUNCTION upgrade_assert_rows() RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    PERFORM upgrade_assert(NOT EXISTS (
        (SELECT id, grp, v::text FROM upgrade_src EXCEPT ALL SELECT id, grp, embedding::text FROM upgrade_rows)
        UNION ALL
        (SELECT id, grp, embedding::text FROM upgrade_rows EXCEPT ALL SELECT id, grp, v::text FROM upgrade_src)
    ), 'row stream equals source');
    PERFORM upgrade_assert(NOT EXISTS (
        (SELECT grp, avg(v)::text, count(*) FROM upgrade_src GROUP BY grp
         EXCEPT ALL SELECT grp, centroid::text, __pgt_count FROM upgrade_centroid)
        UNION ALL
        (SELECT grp, centroid::text, __pgt_count FROM upgrade_centroid
         EXCEPT ALL SELECT grp, avg(v)::text, count(*) FROM upgrade_src GROUP BY grp)
    ), 'centroid equals native AVG');
    PERFORM upgrade_assert(EXISTS (
        SELECT 1 FROM pgtrickle.pgt_centroid_states c JOIN pgtrickle.pgt_stream_tables t USING (pgt_id)
        WHERE t.pgt_relid = 'upgrade_centroid'::regclass AND c.baseline_frontier = t.frontier
        AND c.materialized_xid IS NULL
    ), 'centroid state remains bound to current frontier');
END
$$;
SELECT upgrade_assert_rows();
CREATE FUNCTION upgrade_snapshot() RETURNS jsonb LANGUAGE sql AS $$
SELECT jsonb_build_object(
    'extension_oid', (SELECT oid FROM pg_extension WHERE extname='vector'),
    'streams', (SELECT jsonb_agg(to_jsonb(t) ORDER BY t.pgt_id)
        FROM (SELECT pgt_id, pgt_relid, defining_query, frontier FROM pgtrickle.pgt_stream_tables
              WHERE pgt_relid IN ('upgrade_rows'::regclass, 'upgrade_centroid'::regclass)) t),
    'indexes', (SELECT jsonb_agg(jsonb_build_array(i.indexrelid, pg_relation_filenode(i.indexrelid),
                   pg_get_indexdef(i.indexrelid), i.indisvalid, i.indisready) ORDER BY i.indexrelid)
        FROM pg_index i WHERE i.indexrelid IN ('upgrade_hnsw'::regclass, 'upgrade_ivf'::regclass)),
    'subscriptions', (SELECT jsonb_agg(to_jsonb(s) ORDER BY to_jsonb(s))
        FROM pgtrickle.pgt_distance_subscriptions s),
    'states', (SELECT jsonb_agg(to_jsonb(c) ORDER BY to_jsonb(c))
        FROM pgtrickle.pgt_centroid_states c),
    'groups', (SELECT jsonb_agg(to_jsonb(g) ORDER BY to_jsonb(g))
        FROM pgtrickle.pgt_centroid_groups g)
)
$$;
SELECT upgrade_assert((SELECT count(*) = 2 AND bool_and(indisvalid AND indisready)
    FROM pg_index WHERE indexrelid IN ('upgrade_hnsw'::regclass, 'upgrade_ivf'::regclass)),
    'old indexes ready and valid');
CREATE TABLE upgrade_saved AS SELECT upgrade_snapshot() AS metadata;
