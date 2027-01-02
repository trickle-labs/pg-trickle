CREATE TABLE pending_small_src (id bigint PRIMARY KEY);
INSERT INTO pending_small_src SELECT g FROM generate_series(1, 1000) AS g;
SELECT pgtrickle.create_stream_table(
    'pending_small_fast', 'SELECT id FROM pending_small_src', '24h', 'DIFFERENTIAL');
SELECT pgtrickle.create_stream_table(
    'pending_small_slow', 'SELECT id FROM pending_small_src', '24h', 'DIFFERENTIAL');
SELECT pgtrickle.refresh_stream_table('pending_small_fast');
SELECT pgtrickle.refresh_stream_table('pending_small_slow');
INSERT INTO pending_small_src SELECT g FROM generate_series(1001, 1010) AS g;
SELECT format('ANALYZE %I.%I', current_setting('pg_trickle.change_buffer_schema'), buffer_key)
  FROM pgtrickle.pgt_change_buffers
 WHERE source_kind = 'BASE' AND source_id = 'pending_small_src'::regclass::oid::bigint
\gexec
