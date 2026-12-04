#!/usr/bin/env bash
# #1488: a stream table over a stream table loses upstream deltas when a worker refreshes
# s1 -> g as a fused chain (fixed by #1489).
# a (500 000 rows) + b -> s1 (UNION ALL, 1:1) -> g (aggregate), both on a 30 s schedule.
# 6 x 1 000 rows into a, 30 s apart; two minutes later s1 and g must both have grown by 6 000.
# Seen with 0.108.3 and parallel_refresh_mode = on: g grew by 1 000-2 000.
#   IMAGE=... ./1488-fused-chain-delta-loss.sh [on|off]      (~6 min)
cd "$(dirname "$0")" && source ./common.sh
mode="${1:-on}"
start_pg -c pg_trickle.cdc_trigger_mode=row -c pg_trickle.parallel_refresh_mode="$mode"
# shellcheck disable=SC2119  # no psql variables needed here
qf <<'SQL'
CREATE SCHEMA repro;
CREATE TABLE repro.a (id int PRIMARY KEY, k int NOT NULL, v numeric NOT NULL);
CREATE TABLE repro.b (id int PRIMARY KEY, k int NOT NULL, v numeric NOT NULL);
INSERT INTO repro.a SELECT g, g % 4, 1 FROM generate_series(1, 500000) g;
INSERT INTO repro.b SELECT g, g % 4, 1 FROM generate_series(1, 10) g;
ANALYZE repro.a; ANALYZE repro.b;
SELECT pgtrickle.create_stream_table(name => 'repro.s1', query => $$
  SELECT 'a'::text AS src, id, k, v FROM repro.a
  UNION ALL
  SELECT 'b'::text AS src, id, k, v FROM repro.b $$, schedule => '30s', refresh_mode => 'AUTO');
SELECT pgtrickle.create_stream_table(name => 'repro.g', query => $$
  SELECT u.k, sum(u.v) AS total, count(*) AS n
  FROM (SELECT k, v FROM repro.s1) u GROUP BY u.k $$, schedule => '30s', refresh_mode => 'AUTO');
SQL
s1_0=$(q "SELECT count(*) FROM repro.s1"); g_0=$(q "SELECT sum(n) FROM repro.g")
for i in 0 1 2 3 4 5; do
  q "INSERT INTO repro.a SELECT g, g % 4, 1 FROM generate_series(500001 + $i * 1000, 501000 + $i * 1000) g"
  sleep 30
done
sleep 120
s1=$(( $(q "SELECT count(*) FROM repro.s1") - s1_0 )); g=$(( $(q "SELECT sum(n) FROM repro.g") - g_0 ))
hist=$(q "SELECT string_agg(action || ':' || n, ' ' ORDER BY action) FROM (SELECT h.action, count(*) n
  FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id)
  WHERE s.pgt_name = 'g' GROUP BY 1) x")
msg="parallel_refresh_mode=$mode: s1 +$s1, g +$g (expected +6000 each); g refreshes $hist"
[[ "$s1" == 6000 && "$g" == 6000 ]] && result PASS "$msg"
result FAIL "$msg"
