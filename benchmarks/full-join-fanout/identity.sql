-- Compare the same group update with a distinct alias and a colliding one.
SET pg_trickle.refresh_strategy = 'differential';
CREATE TABLE facts(id int PRIMARY KEY,k int);
INSERT INTO facts SELECT n,n FROM generate_series(1,10000) n;
ANALYZE facts;
SELECT pgtrickle.create_stream_table('normal','SELECT count(*) AS n, k AS ak FROM facts GROUP BY k','24h','DIFFERENTIAL');
SELECT pgtrickle.create_stream_table('collision','SELECT count(*) AS k, k AS ak FROM facts GROUP BY k','24h','DIFFERENTIAL');
CREATE TEMP TABLE samples(batch int, stream text, refresh_ms numeric);
DO $$
DECLARE
    name text;
    start_at timestamptz;
BEGIN
    FOR i IN 1..24 LOOP
        INSERT INTO facts VALUES (10000+i, 7000);
        COMMIT;
        FOREACH name IN ARRAY (CASE WHEN i%2=1 THEN ARRAY['normal','collision'] ELSE ARRAY['collision','normal'] END) LOOP
            start_at := clock_timestamp();
            PERFORM pgtrickle.refresh_stream_table(name);
            COMMIT;
            INSERT INTO samples VALUES (i,name,1000*extract(epoch FROM clock_timestamp()-start_at));
            COMMIT;
        END LOOP;
        IF EXISTS (WITH ref AS (SELECT count(*), k FROM facts GROUP BY k)
            (TABLE ref EXCEPT ALL SELECT n,ak FROM normal)
            UNION ALL (SELECT n,ak FROM normal EXCEPT ALL TABLE ref)
            UNION ALL (TABLE ref EXCEPT ALL SELECT k,ak FROM collision)
            UNION ALL (SELECT k,ak FROM collision EXCEPT ALL TABLE ref))
        THEN RAISE EXCEPTION 'wrong group after batch %',i; END IF;
    END LOOP;
    IF (SELECT count(*) FROM pgtrickle.pgt_refresh_history
        WHERE initiated_by='MANUAL' AND status='COMPLETED' AND action='DIFFERENTIAL'
          AND NOT was_full_fallback AND merge_strategy_used IS NOT NULL AND merge_strategy_used <> 'FULL') <> 48
    THEN RAISE EXCEPTION 'expected 48 differential refreshes'; END IF;
END $$;
COPY samples TO STDOUT WITH (FORMAT csv, HEADER);
SELECT stream, percentile_disc(ARRAY[0.5,0.95]) WITHIN GROUP (ORDER BY refresh_ms)
FROM samples GROUP BY stream ORDER BY stream;
