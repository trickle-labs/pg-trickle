#!/usr/bin/env bash
# #1552: an aggregate over a large 1:1 stream table copied the whole upstream stream table
# (CREATE TEMP TABLE __pgt_bound_... AS) on every differential refresh (fixed by #1556).
# a (N rows, ~300 bytes each) + b -> s1 (UNION ALL, 1:1) -> g (SUM/COUNT), 30 s schedules.
# g is the only consumer of s1, so the worker runs s1 -> g as a fused chain, as in the field.
# 6 x 1 000 inserts into a, 30 s apart, then one delete of 500 rows; afterwards s1 and g must
# equal their defining queries and no refresh may have materialized the bounded source.
# Field numbers (25.7 M rows upstream): g median 14 ms -> 288 s per refresh.
#   IMAGE=... [G_AGG=max] ./1552-bounded-source-copy.sh [N]      (N default 3 000 000, ~8 min)
# G_AGG=max keeps the per-group maximum instead: deletes then need a group rescan of s1, so the
# delta SQL does read the bounded source (checks that path for correctness).
cd "$(dirname "$0")" && source ./common.sh
n="${1:-3000000}"; agg="${G_AGG:-sum}"
start_pg -c shared_preload_libraries=pg_trickle,pg_stat_statements -c pg_stat_statements.track=all \
  -c pg_trickle.cdc_trigger_mode=row -c pg_trickle.parallel_refresh_mode=on \
  -c pg_trickle.planner_aggressive=off -c shared_buffers=1GB -c work_mem=64MB -c max_wal_size=4GB
q "CREATE EXTENSION pg_stat_statements"
qf -v n="$n" <<'SQL'
CREATE SCHEMA repro;
CREATE TABLE repro.a (id int PRIMARY KEY, k int NOT NULL, m int NOT NULL, v numeric NOT NULL, pad text);
CREATE TABLE repro.b (id int PRIMARY KEY, k int NOT NULL, m int NOT NULL, v numeric NOT NULL, pad text);
INSERT INTO repro.a SELECT g, g % 5000, g % 12, (g % 97)::numeric, repeat('x', 300) FROM generate_series(1, :n) g;
INSERT INTO repro.b SELECT g, g % 5000, g % 12, 1, 'b' FROM generate_series(1, 10) g;
ANALYZE repro.a; ANALYZE repro.b;
SELECT pgtrickle.create_stream_table(name => 'repro.s1', query => $$
  SELECT 'a'::text AS src, id, k, m, v, pad FROM repro.a
  UNION ALL
  SELECT 'b'::text AS src, id, k, m, v, pad FROM repro.b $$, schedule => '30s', refresh_mode => 'AUTO');
SQL
q "SELECT pgtrickle.create_stream_table(name => 'repro.g', query => \$\$SELECT u.src, u.k, u.m, $agg(u.v) AS agg, count(*) AS n
   FROM (SELECT src, k, m, v FROM repro.s1) u GROUP BY u.src, u.k, u.m\$\$, schedule => '30s', refresh_mode => 'AUTO')" > /dev/null
q "SELECT pg_stat_statements_reset()" > /dev/null
t0=$(q "SELECT now()")
for i in 0 1 2 3 4 5; do
  q "INSERT INTO repro.a SELECT g, g % 5000, g % 12, 1000, 'new' FROM generate_series($n + 1 + $i * 1000, $n + 1000 + $i * 1000) g"
  sleep 30
done
q "DELETE FROM repro.a WHERE id > $n AND id <= $n + 500"
sleep 150
# both directions of EXCEPT ALL; parenthesized because EXCEPT ALL binds like UNION ALL
chk() { q "SELECT (SELECT count(*) FROM (SELECT * FROM $1 EXCEPT ALL ($2)) x) + (SELECT count(*) FROM (($2) EXCEPT ALL SELECT * FROM $1) y)"; }
d_s1=$(chk "(SELECT src, id, k, m, v, pad FROM repro.s1)" \
  "SELECT 'a'::text, id, k, m, v, pad FROM repro.a UNION ALL SELECT 'b'::text, id, k, m, v, pad FROM repro.b")
d_g=$(chk "(SELECT src, k, m, agg, n FROM repro.g)" \
  "SELECT src, k, m, $agg(v), count(*) FROM (SELECT 'a'::text src, k, m, v FROM repro.a UNION ALL SELECT 'b', k, m, v FROM repro.b) u GROUP BY 1, 2, 3")
copies=$(q "SELECT coalesce(sum(calls), 0) FROM pg_stat_statements WHERE query LIKE 'CREATE TEMP TABLE pg_temp.\"__pgt_bound_%'")
stats=$(q "SELECT string_agg(s.pgt_name || ' ' || h.action || ' n=' || h.n || ' median=' || h.med || 'ms max=' || h.mx || 'ms', ', ' ORDER BY s.pgt_name, h.action)
  FROM (SELECT pgt_id, action, count(*) n, round(percentile_cont(0.5) WITHIN GROUP (ORDER BY duration_ms)) med, round(max(duration_ms)) mx
        FROM pgtrickle.pgt_refresh_history WHERE start_time >= '$t0' AND action <> 'NO_DATA' GROUP BY 1, 2) h
  JOIN pgtrickle.pgt_stream_tables s USING (pgt_id)")
msg="N=$n G_AGG=$agg: differences s1=$d_s1 g=$d_g (expected 0), bounded-source copies=$copies (expected 0); $stats"
[[ "$d_s1" == 0 && "$d_g" == 0 && "$copies" == 0 ]] && result PASS "$msg"
result FAIL "$msg"
