SET auto_explain.log_min_duration = -1;
INSERT INTO ffavail.lock_samples
SELECT :run_id, statement_timestamp(), a.application_name, a.pid,
       a.wait_event_type, a.wait_event, l.locktype,
       CASE WHEN c.oid IS NULL THEN NULL ELSE format('%I.%I', n.nspname, c.relname) END,
       l.mode, l.granted, pg_blocking_pids(a.pid), left(a.query, 240)
  FROM pg_stat_activity a
  LEFT JOIN pg_locks l ON l.pid = a.pid AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database())
  LEFT JOIN pg_class c ON c.oid = l.relation
  LEFT JOIN pg_namespace n ON n.oid = c.relnamespace
 WHERE a.datname = current_database() AND a.pid <> pg_backend_pid()
   AND (a.wait_event_type = 'Lock' OR l.relation IN
       ('ffsrc_4.erp_sales_a'::regclass, 'ffsrc_4.erp_sales_b'::regclass,
        'silver_4.umsatzstatistik'::regclass, 'gold_4.umsatz_kunde_monat'::regclass));
