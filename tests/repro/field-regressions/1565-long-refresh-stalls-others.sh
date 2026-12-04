#!/usr/bin/env bash
# #1565: one long differential refresh stalls unrelated stream tables, although
# parallel_refresh_mode = on. In the field a 72 s refresh of one stream table stopped all 18
# others, including ones with entirely different sources.
# a (N rows) -> sa (1:1, 10 s) -> ga (SUM over sa, 10 s); independent t -> st (1:1, 5 s) gets
# 10 rows every 5 s. One DELETE of 90 % of a makes the next refresh of sa long (~100 s with the
# default N). st must keep refreshing meanwhile: longest gap between its refreshes <= 30 s.
# Expected to FAIL until #1565 is fixed (main at 3732349: 0 refreshes of st, gap ~120 s).
#   IMAGE=... ./1565-long-refresh-stalls-others.sh [N]      (N default 4 000 000, ~5 min)
#   PG_EXTRA="-c pg_trickle.adaptive_workers=off" ... to try settings
cd "$(dirname "$0")" && source ./common.sh
n="${1:-4000000}"; max_gap=30
# shellcheck disable=SC2086  # PG_EXTRA is a list of postgres arguments
start_pg -c pg_trickle.cdc_trigger_mode=row -c pg_trickle.parallel_refresh_mode=on \
  -c pg_trickle.planner_aggressive=off -c pg_trickle.refresh_strategy=differential \
  -c pg_trickle.max_buffer_rows=10000000 -c shared_buffers=1GB -c max_wal_size=8GB ${PG_EXTRA:-}
qf -v n="$n" <<'SQL'
CREATE SCHEMA r;
CREATE TABLE r.a (id int PRIMARY KEY, k int NOT NULL, v numeric NOT NULL, pad text);
INSERT INTO r.a SELECT g, g % 1000, 1, repeat('x', 100) FROM generate_series(1, :n) g;
CREATE TABLE r.t (id serial PRIMARY KEY, v int NOT NULL);
ANALYZE r.a;
SELECT pgtrickle.create_stream_table(name => 'r.sa', query => $$SELECT id, k, v, pad FROM r.a$$,
  schedule => '10s', refresh_mode => 'DIFFERENTIAL');
SELECT pgtrickle.create_stream_table(name => 'r.ga', query => $$SELECT k, sum(v) AS s, count(*) AS n
  FROM (SELECT k, v FROM r.sa) x GROUP BY k$$, schedule => '10s', refresh_mode => 'DIFFERENTIAL');
SELECT pgtrickle.create_stream_table(name => 'r.st', query => $$SELECT id, v FROM r.t$$,
  schedule => '5s', refresh_mode => 'DIFFERENTIAL');
SQL
sleep 20
( for i in $(seq 1 60); do q "INSERT INTO r.t (v) SELECT $i FROM generate_series(1, 10)"; sleep 5; done ) &
feeder=$!
sleep 20
q "DELETE FROM r.a WHERE id % 10 <> 0"
t0=$(date +%s)
until [[ "$(q "SELECT count(*) FROM r.sa")" == "$(q "SELECT count(*) FROM r.a")" ]]; do
  (( $(date +%s) - t0 > 900 )) && result INCONCLUSIVE "N=$n: sa did not catch up within 900 s"
  sleep 2
done
sleep 15
kill "$feeder" 2> /dev/null || true; wait "$feeder" 2> /dev/null || true
read -r big during gap <<< "$(q "WITH b AS (
    SELECT h.start_time s, h.start_time + h.duration_ms * interval '1 ms' e, h.duration_ms
    FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id)
    WHERE s.pgt_name = 'sa' AND h.delta_row_count > 1000 ORDER BY h.refresh_id DESC LIMIT 1),
  st AS (
    SELECT h.start_time, lag(h.start_time) OVER (ORDER BY h.start_time) prev
    FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id)
    WHERE s.pgt_name = 'st')
  SELECT round(max(b.duration_ms) / 1000), count(*) FILTER (WHERE st.start_time BETWEEN b.s AND b.e),
         round(extract(epoch FROM max(st.start_time - st.prev)))
  FROM b, st" | tr '|' ' ')"
msg="N=$n ${PG_EXTRA:-}: long refresh of sa ${big}s; st refreshed $during times meanwhile, longest gap ${gap}s (limit ${max_gap}s, schedule 5s)"
[[ -z "$big" || "$big" -lt $((2 * max_gap)) ]] && result INCONCLUSIVE "$msg; refresh of sa too short to tell, raise N"
[[ "$gap" -le "$max_gap" ]] && result PASS "$msg"
result FAIL "$msg"
