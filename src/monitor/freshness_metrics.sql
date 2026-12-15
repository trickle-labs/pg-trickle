SELECT st.pgt_name::text, st.pgt_schema::text,
       st.freshness_deadline_ms, f.p50_freshness_ms,
       f.p95_freshness_ms, f.p99_freshness_ms,
       COALESCE(f.sla_status, 'INSUFFICIENT_DATA')::text AS sla_status,
       CASE WHEN f.sla_status = 'BREACHING' AND f.breach_started_at IS NOT NULL
            THEN GREATEST(EXTRACT(EPOCH FROM (clock_timestamp() - f.breach_started_at)), 0)
            ELSE 0
       END::float8 AS breach_seconds
  FROM pgtrickle.pgt_stream_tables st
  LEFT JOIN pgtrickle.pgt_freshness_controller_state f ON f.pgt_id = st.pgt_id
 WHERE st.target_freshness_mode = 'INTERVAL'
 ORDER BY st.pgt_schema, st.pgt_name
