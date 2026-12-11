#!/usr/bin/env bash
# #1488: a stream table over a stream table loses upstream deltas when a worker refreshes
# s1 -> g as a fused chain (fixed by #1489).
# a (N rows) + b -> s1 (UNION ALL, 1:1) -> g (aggregate), both on a 30 s schedule.
# 6 x 1 000 rows into a, 30 s apart; afterwards s1 and g must match their defining queries
# via bidirectional EXCEPT ALL, fused-chain execution must be observed (when mode=on), and
# differential refreshes must succeed without FULL fallback.
# Seen with 0.108.3 and parallel_refresh_mode = on: g grew by 1 000-2 000.
#   IMAGE=... ./1488-fused-chain-delta-loss.sh [on|off]      (~5-6 min)
cd "$(dirname "$0")" && source ./common.sh

mode="${1:-on}"
if [[ "$mode" != "on" && "$mode" != "off" ]]; then
  echo "Usage: $0 [on|off]" >&2
  exit 3
fi

n="${N:-500000}"
batch_size="${BATCH_SIZE:-1000}"
batches="${BATCHES:-6}"
batch_interval="${BATCH_INTERVAL_SECS:-30}"
converge_timeout="${CONVERGE_TIMEOUT_SECS:-120}"
CASE_ID="${CASE_ID:-${CASE}-${mode}}"
WORKLOAD_PARAMS="{\"parallel_refresh_mode\":\"$mode\",\"n\":$n,\"batch_size\":$batch_size,\"batches\":$batches,\"batch_interval_secs\":$batch_interval}"

start_pg -c pg_trickle.cdc_trigger_mode=row -c pg_trickle.parallel_refresh_mode="$mode"
# shellcheck disable=SC2119  # no psql variables needed here
qf -v n="$n" <<'SQL'
CREATE SCHEMA repro;
CREATE TABLE repro.a (id int PRIMARY KEY, k int NOT NULL, v numeric NOT NULL);
CREATE TABLE repro.b (id int PRIMARY KEY, k int NOT NULL, v numeric NOT NULL);
INSERT INTO repro.a SELECT g, g % 4, 1 FROM generate_series(1, :n) g;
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

s1_id=$(q "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_schema = 'repro' AND pgt_name = 's1'")
g_id=$(q "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_schema = 'repro' AND pgt_name = 'g'")
init_refresh_id=$(q "SELECT COALESCE(max(refresh_id), 0) FROM pgtrickle.pgt_refresh_history")
init_job_id=$(q "SELECT COALESCE(max(job_id), 0) FROM pgtrickle.pgt_scheduler_jobs")

s1_0=$(q "SELECT count(*) FROM repro.s1")
g_0=$(q "SELECT COALESCE(sum(n), 0) FROM repro.g")
expected_added=$(( batches * batch_size ))
want_s1=$(( s1_0 + expected_added ))
want_g=$(( g_0 + expected_added ))

for (( i = 0; i < batches; i++ )); do
  start_id=$(( n + 1 + i * batch_size ))
  end_id=$(( n + (i + 1) * batch_size ))
  q "INSERT INTO repro.a SELECT g, g % 4, 1 FROM generate_series($start_id, $end_id) g"
  sleep_interruptible "$batch_interval"
done

# Wait up to converge_timeout for s1 and g to converge and any active chain job to finish.
wait_for_sql \
  "SELECT (SELECT count(*) FROM repro.s1) = $want_s1
      AND (SELECT COALESCE(sum(n), 0) FROM repro.g) = $want_g
      AND NOT EXISTS (SELECT 1 FROM pgtrickle.pgt_scheduler_jobs WHERE status IN ('QUEUED', 'RUNNING') AND member_pgt_ids && ARRAY[$s1_id, $g_id]::bigint[])" \
  "$converge_timeout" 2 "s1 and g convergence" || true

s1_added=$(( $(q "SELECT count(*) FROM repro.s1") - s1_0 ))
g_added=$(( $(q "SELECT COALESCE(sum(n), 0) FROM repro.g") - g_0 ))

d_s1=$(bidir_except_all \
  "SELECT src, id, k, v FROM repro.s1" \
  "SELECT 'a'::text AS src, id, k, v FROM repro.a UNION ALL SELECT 'b'::text AS src, id, k, v FROM repro.b")
d_g=$(bidir_except_all \
  "SELECT k, total, n FROM repro.g" \
  "SELECT u.k, sum(u.v) AS total, count(*) AS n FROM (SELECT k, v FROM repro.a UNION ALL SELECT k, v FROM repro.b) u GROUP BY u.k")

read -r s1_diff g_diff full_after failed_after <<< "$(q "
  SELECT
    count(*) FILTER (WHERE pgt_id = $s1_id AND action = 'DIFFERENTIAL' AND status = 'COMPLETED'),
    count(*) FILTER (WHERE pgt_id = $g_id AND action = 'DIFFERENTIAL' AND status = 'COMPLETED'),
    count(*) FILTER (WHERE pgt_id IN ($s1_id, $g_id) AND (action IN ('FULL', 'REINITIALIZE') OR was_full_fallback OR COALESCE(merge_strategy_used, '') = 'FULL')),
    count(*) FILTER (WHERE pgt_id IN ($s1_id, $g_id) AND status = 'FAILED')
  FROM pgtrickle.pgt_refresh_history
  WHERE refresh_id > $init_refresh_id" | tr '|' ' ')"

fused_jobs=$(q "SELECT count(*) FROM pgtrickle.pgt_scheduler_jobs
  WHERE job_id > $init_job_id AND unit_kind = 'fused_chain' AND status = 'SUCCEEDED'
    AND member_pgt_ids @> ARRAY[$s1_id, $g_id]::bigint[]")

hist=$(q "SELECT COALESCE(string_agg(action || ':' || n, ' ' ORDER BY action), 'none') FROM (
  SELECT h.action, count(*) n
  FROM pgtrickle.pgt_refresh_history h
  WHERE h.pgt_id = $g_id AND h.refresh_id > $init_refresh_id
  GROUP BY 1) x")

case_diagnostics() {
  local out_dir="$1"
  {
    echo "d_s1=$d_s1"
    echo "d_g=$d_g"
    echo "s1_added=$s1_added"
    echo "g_added=$g_added"
    echo "s1_diff=$s1_diff"
    echo "g_diff=$g_diff"
    echo "full_after=$full_after"
    echo "failed_after=$failed_after"
    echo "fused_jobs=$fused_jobs"
  } > "$out_dir/correctness.txt"
}

record_metric "parallel_refresh_mode" "$mode"
record_metric "s1_added" "$s1_added"
record_metric "g_added" "$g_added"
record_metric "d_s1" "$d_s1"
record_metric "d_g" "$d_g"
record_metric "s1_diff_refreshes" "$s1_diff"
record_metric "g_diff_refreshes" "$g_diff"
record_metric "post_init_full_refreshes" "$full_after"
record_metric "failed_refreshes" "$failed_after"
record_metric "fused_chain_jobs" "$fused_jobs"

msg="parallel_refresh_mode=$mode: s1 +$s1_added (diff=$d_s1), g +$g_added (diff=$d_g, expected +$expected_added each); fused_jobs=$fused_jobs; post_init_full=$full_after; g refreshes $hist"

if [[ "$d_s1" != 0 || "$d_g" != 0 || "$s1_added" != "$expected_added" || "$g_added" != "$expected_added" ]]; then
  result FAIL "$msg"
fi
if [[ "$full_after" != 0 || "$failed_after" != 0 ]]; then
  result FAIL "$msg (unexpected FULL fallback or failed refresh)"
fi
if [[ "$s1_diff" -lt 1 || "$g_diff" -lt 1 ]]; then
  result INCONCLUSIVE "$msg (differential refresh path not exercised)"
fi
if [[ "$mode" == "on" && "$fused_jobs" -lt 1 ]]; then
  result INCONCLUSIVE "$msg (fused-chain worker execution was not observed)"
fi
result PASS "$msg"
