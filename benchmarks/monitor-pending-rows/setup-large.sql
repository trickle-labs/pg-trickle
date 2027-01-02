CREATE TABLE pending_large_src (id bigint PRIMARY KEY);
INSERT INTO pending_large_src SELECT g FROM generate_series(1, 1000) AS g;
SELECT pgtrickle.create_stream_table(
    'pending_large_fast', 'SELECT id FROM pending_large_src', '24h', 'DIFFERENTIAL');
SELECT pgtrickle.create_stream_table(
    'pending_large_slow', 'SELECT id FROM pending_large_src', '24h', 'DIFFERENTIAL');
SELECT pgtrickle.refresh_stream_table('pending_large_fast');
SELECT pgtrickle.refresh_stream_table('pending_large_slow');
INSERT INTO pending_large_src SELECT g FROM generate_series(1001, 51000) AS g;
SELECT pgtrickle.refresh_stream_table('pending_large_fast');
INSERT INTO pending_large_src SELECT g FROM generate_series(51001, 51010) AS g;
SELECT format('ANALYZE %I.%I', current_setting('pg_trickle.change_buffer_schema'), buffer_key)
  FROM pgtrickle.pgt_change_buffers
 WHERE source_kind = 'BASE'
   AND source_id IN (
       'pending_small_src'::regclass::oid::bigint,
       'pending_large_src'::regclass::oid::bigint)
\gexec
