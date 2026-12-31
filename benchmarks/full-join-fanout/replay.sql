-- Run with psql -X -v ON_ERROR_STOP=1 in a fresh E2E database.
SET pg_trickle.refresh_strategy = 'differential';
SET client_min_messages = warning;
CREATE TABLE orders (id int PRIMARY KEY, k int);
CREATE TABLE items (id int PRIMARY KEY, k int);
INSERT INTO orders SELECT i,i FROM generate_series(1,10000) i;
INSERT INTO items SELECT i,i FROM generate_series(101,10000) i;
ANALYZE orders;
ANALYZE items;
SELECT pgtrickle.create_stream_table('counts',
    'SELECT coalesce(o.k,p.k) AS k, count(*) AS copies
     FROM orders o FULL JOIN items p ON o.k=p.k GROUP BY coalesce(o.k,p.k)',
    '24h','DIFFERENTIAL');
CREATE TEMP TABLE samples(batch int, ingest_ms numeric, refresh_ms numeric,
                          extra bigint, missing bigint);
DO $$
DECLARE
    started timestamptz;
    written timestamptz;
    refreshed timestamptz;
BEGIN
    FOR b IN 1..50 LOOP
        started := clock_timestamp();
        IF b % 2 = 1 THEN
            INSERT INTO orders SELECT 10000+i,i FROM generate_series(1,100) i;
            INSERT INTO items SELECT i,i FROM generate_series(1,100) i;
        ELSE
            DELETE FROM orders WHERE id > 10000;
            DELETE FROM items WHERE id <= 100;
        END IF;
        COMMIT;
        written := clock_timestamp();
        PERFORM pgtrickle.refresh_stream_table('counts');
        COMMIT;
        refreshed := clock_timestamp();
        INSERT INTO samples
        WITH expected AS (
            SELECT coalesce(o.k,p.k), count(*)
            FROM orders o FULL JOIN items p ON o.k=p.k GROUP BY coalesce(o.k,p.k)
        )
        SELECT b, 1000*extract(epoch FROM written-started), 1000*extract(epoch FROM refreshed-written),
            (SELECT count(*) FROM (SELECT k,copies FROM counts EXCEPT ALL TABLE expected) x),
            (SELECT count(*) FROM (TABLE expected EXCEPT ALL SELECT k,copies FROM counts) x);
        COMMIT;
    END LOOP;
END $$;
COPY samples TO STDOUT WITH (FORMAT csv, HEADER);
SELECT percentile_disc(ARRAY[0.5,0.95]) WITHIN GROUP (ORDER BY ingest_ms),
       percentile_disc(ARRAY[0.5,0.95]) WITHIN GROUP (ORDER BY refresh_ms) FROM samples;
DO $$
BEGIN
    IF (SELECT count(*) FROM pgtrickle.pgt_refresh_history h
        JOIN pgtrickle.pgt_stream_tables USING (pgt_id)
        WHERE pgt_name='counts' AND initiated_by='MANUAL' AND action='DIFFERENTIAL'
          AND h.status='COMPLETED' AND NOT was_full_fallback
          AND merge_strategy_used IN ('merge','merge_prepared','explicit_dml')) <> 50 THEN
        RAISE EXCEPTION 'expected 50 differential refreshes';
    END IF;
    IF EXISTS (SELECT FROM samples WHERE extra + missing > 0) THEN
        RAISE EXCEPTION 'counts differ from the native FULL JOIN';
    END IF;
END $$;
