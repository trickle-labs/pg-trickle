SELECT format(
$plan$
EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)
SELECT count(*)
  FROM %I.%I cb
 WHERE cb.lsn > %L::pg_lsn
$plan$,
       current_setting('pg_trickle.change_buffer_schema'), b.buffer_key,
       COALESCE(st.frontier->'sources'->b.source_id::text->>'lsn', '0/0'))
  FROM pgtrickle.pgt_change_buffers b
  JOIN pgtrickle.pgt_dependencies d
    ON d.source_type <> 'STREAM_TABLE'
   AND b.source_kind = 'BASE'
   AND b.source_id = d.source_relid::bigint
  JOIN pgtrickle.pgt_stream_tables st ON st.pgt_id = d.pgt_id
 WHERE st.pgt_name IN ('pending_large_fast', 'pending_large_slow')
 ORDER BY st.pgt_name
\gexec
