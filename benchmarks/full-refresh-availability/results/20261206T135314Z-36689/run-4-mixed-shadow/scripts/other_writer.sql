SET application_name = 'ffavail-other-writer';
SET log_min_duration_statement = 0;
SET auto_explain.log_min_duration = -1;
INSERT INTO other_4.source (k, v) VALUES ((random() * 1000)::integer, (random() * 1000000)::bigint);
